/// The object store below `zoubun-file-store`: its state, and the operations the crate calls.
///
/// **Covers** the conditional create, the get (whole, ranged, and conditional on a version), the
/// listing under a group's segment from an offset, and the delete. Each outcome an operation can
/// have is an action of its own.
///
/// **Leaves out** what the crate never calls, such as an overwriting put and a copy. Also the write
/// of a file in parts: the model check of the writer, `src/tests/check_writer.rs`, holds it, and the
/// simulation of ZAIL reaches its faults. Also the listing of groups, objects that something else
/// wrote, and how a key is spelled: Rust alone holds and checks those.
///
/// What the store promises is stated here and nowhere else, as the three constants below. A
/// specification built on the store imports this module and writes no store of its own.
///
/// Every action here assigns the three variables of this module and no other, so an action of the
/// importing specification calls exactly one.
module object_store {
  /// A conditional create is atomic: it never stores an object where there is one.
  const ATOMIC_CREATE: bool
  /// A get sees every write that has returned.
  const CONSISTENT_READ: bool
  /// A listing sees every write that has returned.
  const CONSISTENT_LIST: bool

  type Option[a] = Some(a) | None

  type Segment = Meta | Data
  type Name = Numbered(int) | Identified(int)
  type Key = { group: int, segment: Segment, name: Name, extension: str }

  /// Content is opaque: a number that the importing specification gives a meaning.
  /// The version stands for the ETag, and tells two objects apart that had the same key.
  type Object = { content: int, version: int }

  /// A write whose caller already has an error, and that can still be applied.
  type Effect = LateCreate({ key: Key, content: int }) | LateDelete(Key)

  type Condition = Always | IfVersion(int)
  type Offset = FromStart | After(int)

  /// The objects that exist. A key that is not in the map has no object.
  var objects: Key -> Object
  /// How many objects each key has held. A key that is not in the map has held none.
  var versions: Key -> int
  /// The effects in flight, with how many there are of each. A set would hide that the same write
  /// is in flight twice, and the second one matters after a delete.
  var inFlight: Effect -> int

  pure def without(m: a -> b, key: a): a -> b =
    m.keys().exclude(Set(key)).mapBy(k => m.get(k))

  pure def countOf(m: a -> int, key: a): int =
    if (m.keys().contains(key)) m.get(key) else 0

  pure def oneLess(effects: Effect -> int, effect: Effect): Effect -> int =
    if (effects.get(effect) > 1) effects.set(effect, effects.get(effect) - 1)
    else effects.without(effect)

  pure def isBeyond(name: Name, offset: Offset): bool =
    match offset {
      | FromStart => true
      | After(n) => isAbove(name, n)
    }

  pure def isAbove(name: Name, n: int): bool =
    match name {
      | Numbered(m) => m > n
      | Identified(_) => true
    }

  pure def under(store: Key -> Object, group: int, segment: Segment, offset: Offset): Set[Key] =
    store.keys().filter(k => k.group == group and k.segment == segment and k.name.isBeyond(offset))

  pure def meets(object: Object, condition: Condition): bool =
    match condition {
      | Always => true
      | IfVersion(v) => object.version == v
    }

  def has(key: Key): bool = objects.keys().contains(key)

  /// There is an object at `key`, and it is the one the condition asks for.
  def matches(key: Key, condition: Condition): bool =
    if (has(key)) objects.get(key).meets(condition) else false

  def canCreate(key: Key): bool = not(ATOMIC_CREATE) or not(has(key))

  /// What a complete listing can return.
  def listings(group: int, segment: Segment, offset: Offset): Set[Set[Key]] = {
    val matching = objects.under(group, segment, offset)
    if (CONSISTENT_LIST) Set(matching) else matching.powerset()
  }

  action storeInit: bool = all {
    objects' = Map(),
    versions' = Map(),
    inFlight' = Map(),
  }

  /// Nothing in the store changes.
  action untouched: bool = all {
    objects' = objects,
    versions' = versions,
    inFlight' = inFlight,
  }

  action write(key: Key, content: int): bool = {
    val version = versions.countOf(key) + 1
    all {
      objects' = objects.put(key, { content: content, version: version }),
      versions' = versions.put(key, version),
    }
  }

  action erase(key: Key): bool = all {
    objects' = objects.without(key),
    versions' = versions,
  }

  action putApplied(key: Key, content: int): bool = all {
    canCreate(key),
    write(key, content),
    inFlight' = inFlight,
  }

  action putExists(key: Key): bool = all { has(key), untouched }

  /// The object is stored, and the caller gets an error.
  action putLostReply(key: Key, content: int): bool = putApplied(key, content)

  /// The object is not stored, and the caller gets an error.
  action putFailed: bool = untouched

  /// The caller gets an error, and the create can still be applied.
  action putLate(key: Key, content: int): bool = {
    val effect = LateCreate({ key: key, content: content })
    all {
      objects' = objects,
      versions' = versions,
      inFlight' = inFlight.put(effect, inFlight.countOf(effect) + 1),
    }
  }

  action landPut(key: Key, content: int): bool = {
    val effect = LateCreate({ key: key, content: content })
    all {
      inFlight.keys().contains(effect),
      canCreate(key),
      write(key, content),
      inFlight' = inFlight.oneLess(effect),
    }
  }

  /// A late create that meets an object changes nothing.
  action landPutRefused(key: Key, content: int): bool = {
    val effect = LateCreate({ key: key, content: content })
    all {
      inFlight.keys().contains(effect),
      has(key),
      objects' = objects,
      versions' = versions,
      inFlight' = inFlight.oneLess(effect),
    }
  }

  /// Removing a missing object is no error.
  action removeApplied(key: Key): bool = all { erase(key), inFlight' = inFlight }

  action removeLostReply(key: Key): bool = removeApplied(key)

  action removeFailed: bool = untouched

  action removeLate(key: Key): bool = all {
    objects' = objects,
    versions' = versions,
    inFlight' = inFlight.put(LateDelete(key), inFlight.countOf(LateDelete(key)) + 1),
  }

  action landRemove(key: Key): bool = all {
    inFlight.keys().contains(LateDelete(key)),
    erase(key),
    inFlight' = inFlight.oneLess(LateDelete(key)),
  }

  action getFound(key: Key, condition: Condition): bool = all {
    matches(key, condition),
    untouched,
  }

  /// No object, or not the one the caller asked for.
  action getNotFound(key: Key, condition: Condition): bool = all {
    not(CONSISTENT_READ) or not(matches(key, condition)),
    untouched,
  }

  action getFailed: bool = untouched

  /// An object has two parts, which is enough to tell a part from the whole.
  action getRangeFound(key: Key, condition: Condition, part: int): bool = all {
    Set(0, 1).contains(part),
    getFound(key, condition),
  }

  action getRangeNotFound(key: Key, condition: Condition): bool = getNotFound(key, condition)

  action getRangeFailed: bool = untouched

  action listComplete(group: int, segment: Segment, offset: Offset, found: Set[Key]): bool = all {
    listings(group, segment, offset).contains(found),
    untouched,
  }

  /// The listing fails after `after` objects.
  action listBroken(group: int, segment: Segment, offset: Offset, after: int): bool = all {
    after <= objects.under(group, segment, offset).size(),
    untouched,
  }
}
