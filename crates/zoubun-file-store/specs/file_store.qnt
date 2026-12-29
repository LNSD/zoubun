/// What `zoubun-file-store` promises when replies are lost, writes land late, clients race and
/// restart, over one object store.
///
/// **Covers** what Rust and its types cannot hold: `create`, `publish`, `delete` and `retire`, each
/// with every outcome it can have on a store with a conditional create; the effects in flight; the
/// restart of every client; and the least reading that observes them, which is an entry, an open
/// file and the numbers of a group.
///
/// **Leaves out** every other call, the reads that fail, and malformed names, because none of them
/// depends on the order of events. The predicates in `zoubun_file_store_testing::invariants` check
/// them on the crate itself. Also left out: `Unsupported`, the steps inside a listing, and how names,
/// keys and extensions are spelled.
///
/// **G-1 and G-3 are not about a file written in parts.** Completing one replaces the object at its
/// key, so such a file relies on an ID that no other file has, and not on the atomic create.
///
/// **G-5 holds for an open file only on a store that tells objects apart** (`DISTINCT_VERSIONS`). On
/// a store without ETags, a file opened before a delete reads the bytes of the next file of its ID.
///
/// **Belongs to** `crates/zoubun-file-store`, and changes in the same pull request as the behaviour
/// it covers. `tests/quint-file-store.rs` replays its traces on the real `Vfs`.
///
/// Every operation is one action of `object_store`. The invariants carry the names of the Rust
/// predicates, and they follow from the constants of that module: `file_store_test.qnt` switches
/// each off and shows which invariant breaks.
module file_store {
  import object_store.* from "./object_store"
  export object_store.*

  const CLIENTS: Set[int]
  const GROUPS: Set[int]
  /// Below 10, as are the clients and the files: see `contentOf`.
  const SEQS: Set[int]
  const FILES: Set[int]
  /// Bounds that make an instance finite: objects per key, and effects in flight.
  const MAX_VERSIONS: int
  const MAX_IN_FLIGHT: int

  type Call =
    | Create(Key)
    | Open(Key)
    | Read(Key)
    | Delete(Key)
    | Publish(Key)
    | Entry(Key)
    | Retire(Key)
    | Seqs(int)

  type Outcome =
    | Done
    // `AlreadyExists` of a create, `Taken` of a publish.
    | Exists
    | Indeterminate
    | NotFound
    | Whole(int)
    | Keys(Set[Key])

  type Observation = Nothing | Observed({ call: Call, outcome: Outcome })
  /// `version` is what the store reported when the file was opened, and all that a client knows.
  /// `nth` says which of the objects that the key has held it is. No client sees it: the invariants
  /// need it to tell two objects apart when the store does not.
  type OpenFile = { key: Key, version: int, nth: int }
  type Handle = Closed | Opened(OpenFile)
  type Latest = Nobody | Client(int)

  /// An object from its creation to its removal.
  type Life = {
    // The content it was created with.
    original: int,
    // How many creates or publishes returned `Ok` for it.
    confirmed: int,
  }

  type Picks = {
    client: Option[int],
    group: Option[int],
    segment: Option[Segment],
    name: Option[int],
    writer: Option[int],
  }

  /// What each client observed last.
  var last: int -> Observation
  /// The file each client holds open.
  var handles: int -> Handle
  /// The life of each object that exists and that a client wrote.
  var lives: Key -> Life
  /// The client that made the last step. Its observation is about the store as it is now, because
  /// a step either observes or changes the store for others.
  var latest: Latest
  /// The name and the arguments of the last action. The replay reads them, because `quint test`
  /// records no action. It has the shape of a variant and is a string, so that an observation is
  /// one line.
  var taken: { tag: str, value: Picks }

  pure val NO_PICKS: Picks = {
    client: None, group: None, segment: None, name: None, writer: None,
  }

  pure def entryKey(group: int, seq: int): Key =
    { group: group, segment: Meta, name: Numbered(seq), extension: "entry" }

  pure def fileKey(group: int, file: int): Key =
    { group: group, segment: Data, name: Identified(file), extension: "file" }

  pure def digitOf(name: Name): int =
    match name {
      | Numbered(n) => n
      | Identified(n) => n
    }

  /// What a client writes under a key. Two clients or two keys never share a content.
  pure def contentOf(client: int, key: Key): int = {
    val segment = if (key.segment == Meta) 1 else 2
    1000 * key.group + 100 * segment + 10 * key.name.digitOf() + client
  }

  /// The object at `key` was written, by a call that returned `Ok` if `confirmed` is 1.
  pure def written(known: Key -> Life, key: Key, content: int, confirmed: int): Key -> Life =
    if (known.keys().contains(key)) {
      val life = known.get(key)
      known.set(key, { ...life, confirmed: life.confirmed + confirmed })
    } else {
      known.put(key, { original: content, confirmed: confirmed })
    }

  def confirmedKeys: Set[Key] = lives.keys().filter(k => lives.get(k).confirmed > 0)

  def roomInFlight: bool = inFlight.keys().fold(0, (sum, e) => sum + inFlight.get(e)) < MAX_IN_FLIGHT

  def roomAt(key: Key): bool = versions.countOf(key) < MAX_VERSIONS

  def opened(client: int): Set[OpenFile] =
    match handles.get(client) {
      | Closed => Set()
      | Opened(h) => Set(h)
    }

  action label(tag: str, value: Picks): bool = taken' = { tag: tag, value: value }

  /// A client's call returned. Everything it leaves alone keeps its value.
  action observe(client: int, call: Call, outcome: Outcome): bool = all {
    last' = last.set(client, Observed({ call: call, outcome: outcome })),
    latest' = Client(client),
  }

  action kept: bool = all { handles' = handles, lives' = lives }

  pure def onEntry(client: int, group: int, seq: int): Picks =
    { ...NO_PICKS, client: Some(client), group: Some(group), name: Some(seq) }

  pure def onFile(client: int, group: int, file: int): Picks =
    { ...NO_PICKS, client: Some(client), group: Some(group), name: Some(file) }

  pure def onGroup(client: int, group: int): Picks =
    { ...NO_PICKS, client: Some(client), group: Some(group) }

  action init: bool = all {
    storeInit,
    last' = CLIENTS.mapBy(_ => Nothing),
    handles' = CLIENTS.mapBy(_ => Closed),
    lives' = Map(),
    latest' = Nobody,
    // Not `label`: the translation to TLA+ refuses an action that both `init` and `step` use.
    taken' = { tag: "init", value: NO_PICKS },
  }

  // The writes. `wrote` stands for `create` and `publish`, which differ in the key alone; each
  // outcome of each is still a named action below.

  action wrote(c: int, call: Call, key: Key, outcome: Outcome, confirmed: int): bool = all {
    roomAt(key),
    lives' = lives.written(key, contentOf(c, key), confirmed),
    handles' = handles,
    observe(c, call, outcome),
  }

  action createOk(c: int, g: int, f: int): bool = all {
    putApplied(fileKey(g, f), contentOf(c, fileKey(g, f))),
    wrote(c, Create(fileKey(g, f)), fileKey(g, f), Done, 1),
    label("createOk", onFile(c, g, f)),
  }

  action createExists(c: int, g: int, f: int): bool = all {
    putExists(fileKey(g, f)),
    kept,
    observe(c, Create(fileKey(g, f)), Exists),
    label("createExists", onFile(c, g, f)),
  }

  action createLostReply(c: int, g: int, f: int): bool = all {
    putLostReply(fileKey(g, f), contentOf(c, fileKey(g, f))),
    wrote(c, Create(fileKey(g, f)), fileKey(g, f), Indeterminate, 0),
    label("createLostReply", onFile(c, g, f)),
  }

  action createFailed(c: int, g: int, f: int): bool = all {
    putFailed,
    kept,
    observe(c, Create(fileKey(g, f)), Indeterminate),
    label("createFailed", onFile(c, g, f)),
  }

  action createLate(c: int, g: int, f: int): bool = all {
    roomInFlight,
    putLate(fileKey(g, f), contentOf(c, fileKey(g, f))),
    kept,
    observe(c, Create(fileKey(g, f)), Indeterminate),
    label("createLate", onFile(c, g, f)),
  }

  action publishOk(c: int, g: int, s: int): bool = all {
    putApplied(entryKey(g, s), contentOf(c, entryKey(g, s))),
    wrote(c, Publish(entryKey(g, s)), entryKey(g, s), Done, 1),
    label("publishOk", onEntry(c, g, s)),
  }

  action publishTaken(c: int, g: int, s: int): bool = all {
    putExists(entryKey(g, s)),
    kept,
    observe(c, Publish(entryKey(g, s)), Exists),
    label("publishTaken", onEntry(c, g, s)),
  }

  action publishLostReply(c: int, g: int, s: int): bool = all {
    putLostReply(entryKey(g, s), contentOf(c, entryKey(g, s))),
    wrote(c, Publish(entryKey(g, s)), entryKey(g, s), Indeterminate, 0),
    label("publishLostReply", onEntry(c, g, s)),
  }

  action publishFailed(c: int, g: int, s: int): bool = all {
    putFailed,
    kept,
    observe(c, Publish(entryKey(g, s)), Indeterminate),
    label("publishFailed", onEntry(c, g, s)),
  }

  action publishLate(c: int, g: int, s: int): bool = all {
    roomInFlight,
    putLate(entryKey(g, s), contentOf(c, entryKey(g, s))),
    kept,
    observe(c, Publish(entryKey(g, s)), Indeterminate),
    label("publishLate", onEntry(c, g, s)),
  }

  action erased(c: int, call: Call, key: Key, outcome: Outcome): bool = all {
    lives' = lives.without(key),
    handles' = handles,
    observe(c, call, outcome),
  }

  action deleteOk(c: int, g: int, f: int): bool = all {
    removeApplied(fileKey(g, f)),
    erased(c, Delete(fileKey(g, f)), fileKey(g, f), Done),
    label("deleteOk", onFile(c, g, f)),
  }

  action deleteLostReply(c: int, g: int, f: int): bool = all {
    removeLostReply(fileKey(g, f)),
    erased(c, Delete(fileKey(g, f)), fileKey(g, f), Indeterminate),
    label("deleteLostReply", onFile(c, g, f)),
  }

  action deleteFailed(c: int, g: int, f: int): bool = all {
    removeFailed,
    kept,
    observe(c, Delete(fileKey(g, f)), Indeterminate),
    label("deleteFailed", onFile(c, g, f)),
  }

  action deleteLate(c: int, g: int, f: int): bool = all {
    roomInFlight,
    removeLate(fileKey(g, f)),
    kept,
    observe(c, Delete(fileKey(g, f)), Indeterminate),
    label("deleteLate", onFile(c, g, f)),
  }

  action retireOk(c: int, g: int, s: int): bool = all {
    removeApplied(entryKey(g, s)),
    erased(c, Retire(entryKey(g, s)), entryKey(g, s), Done),
    label("retireOk", onEntry(c, g, s)),
  }

  action retireLostReply(c: int, g: int, s: int): bool = all {
    removeLostReply(entryKey(g, s)),
    erased(c, Retire(entryKey(g, s)), entryKey(g, s), Indeterminate),
    label("retireLostReply", onEntry(c, g, s)),
  }

  action retireFailed(c: int, g: int, s: int): bool = all {
    removeFailed,
    kept,
    observe(c, Retire(entryKey(g, s)), Indeterminate),
    label("retireFailed", onEntry(c, g, s)),
  }

  action retireLate(c: int, g: int, s: int): bool = all {
    roomInFlight,
    removeLate(entryKey(g, s)),
    kept,
    observe(c, Retire(entryKey(g, s)), Indeterminate),
    label("retireLate", onEntry(c, g, s)),
  }

  // The reads.

  action entryOk(c: int, g: int, s: int): bool = all {
    getFound(entryKey(g, s), Always),
    kept,
    observe(c, Entry(entryKey(g, s)), Whole(objects.get(entryKey(g, s)).content)),
    label("entryOk", onEntry(c, g, s)),
  }

  action entryNotFound(c: int, g: int, s: int): bool = all {
    getNotFound(entryKey(g, s), Always),
    kept,
    observe(c, Entry(entryKey(g, s)), NotFound),
    label("entryNotFound", onEntry(c, g, s)),
  }

  action openOk(c: int, g: int, f: int): bool = {
    val key = fileKey(g, f)
    all {
      getFound(key, Always),
      handles' = handles.set(c, Opened({
        key: key, version: objects.get(key).version, nth: versions.get(key),
      })),
      lives' = lives,
      observe(c, Open(key), Done),
      label("openOk", onFile(c, g, f)),
    }
  }

  action openNotFound(c: int, g: int, f: int): bool = all {
    getNotFound(fileKey(g, f), Always),
    kept,
    observe(c, Open(fileKey(g, f)), NotFound),
    label("openNotFound", onFile(c, g, f)),
  }

  action readOk(c: int, key: Key, version: int): bool = all {
    getFound(key, IfVersion(version)),
    kept,
    observe(c, Read(key), Whole(objects.get(key).content)),
    label("readOk", { ...NO_PICKS, client: Some(c) }),
  }

  action readNotFound(c: int, key: Key, version: int): bool = all {
    getNotFound(key, IfVersion(version)),
    kept,
    observe(c, Read(key), NotFound),
    label("readNotFound", { ...NO_PICKS, client: Some(c) }),
  }

  action seqsOk(c: int, g: int, found: Set[Key]): bool = all {
    listComplete(g, Meta, FromStart, found),
    kept,
    observe(c, Seqs(g), Keys(found)),
    label("seqsOk", onGroup(c, g)),
  }

  // What happens without a client.

  action landed(key: Key, tag: str, writer: Option[int]): bool = all {
    handles' = handles,
    last' = last,
    latest' = Nobody,
    label(tag, {
      ...NO_PICKS,
      group: Some(key.group),
      segment: Some(key.segment),
      name: Some(key.name.digitOf()),
      writer: writer,
    }),
  }

  /// A late create or publish of client `c` is applied.
  action landLate(c: int, key: Key): bool = all {
    roomAt(key),
    landPut(key, contentOf(c, key)),
    lives' = lives.written(key, contentOf(c, key), 0),
    landed(key, "landLate", Some(c)),
  }

  /// A late create or publish of client `c` meets an object.
  action landLateRefused(c: int, key: Key): bool = all {
    landPutRefused(key, contentOf(c, key)),
    lives' = lives,
    landed(key, "landLateRefused", Some(c)),
  }

  /// A late delete or retire is applied.
  action landLateRemoval(key: Key): bool = all {
    landRemove(key),
    lives' = lives.without(key),
    landed(key, "landLateRemoval", None),
  }

  /// Every client stops and starts again. What is in flight stays in flight.
  action restart: bool = all {
    untouched,
    last' = CLIENTS.mapBy(_ => Nothing),
    handles' = CLIENTS.mapBy(_ => Closed),
    lives' = lives,
    latest' = Nobody,
    label("restart", NO_PICKS),
  }

  action stepEntries: bool = {
    nondet c = CLIENTS.oneOf()
    nondet g = GROUPS.oneOf()
    nondet s = SEQS.oneOf()
    any {
      publishOk(c, g, s),
      publishTaken(c, g, s),
      publishLostReply(c, g, s),
      publishFailed(c, g, s),
      publishLate(c, g, s),
      entryOk(c, g, s),
      entryNotFound(c, g, s),
      retireOk(c, g, s),
      retireLostReply(c, g, s),
      retireFailed(c, g, s),
      retireLate(c, g, s),
    }
  }

  action stepListing: bool = {
    nondet c = CLIENTS.oneOf()
    nondet g = GROUPS.oneOf()
    nondet found = listings(g, Meta, FromStart).oneOf()
    seqsOk(c, g, found)
  }

  action stepFiles: bool = {
    nondet c = CLIENTS.oneOf()
    nondet g = GROUPS.oneOf()
    nondet f = FILES.oneOf()
    any {
      createOk(c, g, f),
      createExists(c, g, f),
      createLostReply(c, g, f),
      createFailed(c, g, f),
      createLate(c, g, f),
      openOk(c, g, f),
      openNotFound(c, g, f),
      deleteOk(c, g, f),
      deleteLostReply(c, g, f),
      deleteFailed(c, g, f),
      deleteLate(c, g, f),
    }
  }

  action stepOpenFiles: bool = {
    nondet c = CLIENTS.oneOf()
    nondet handle = opened(c).oneOf()
    any {
      readOk(c, handle.key, handle.version),
      readNotFound(c, handle.key, handle.version),
    }
  }

  /// Every key an instance can write.
  def allKeys: Set[Key] =
    tuples(GROUPS, SEQS).map(((g, s)) => entryKey(g, s))
      .union(tuples(GROUPS, FILES).map(((g, f)) => fileKey(g, f)))

  action stepLate: bool = {
    nondet c = CLIENTS.oneOf()
    nondet key = allKeys.oneOf()
    any {
      landLate(c, key),
      landLateRefused(c, key),
      landLateRemoval(key),
    }
  }

  action step: bool = any {
    stepEntries,
    stepListing,
    stepFiles,
    stepOpenFiles,
    stepLate,
    restart,
  }

  /// The same steps, for sampling: the simulator picks a branch at random, and a branch that is
  /// listed twice is picked twice as often. Without it a restart closes most files before anything
  /// of interest happens to them.
  action weightedStep: bool = any {
    step,
    stepEntries,
    stepEntries,
    stepFiles,
    stepFiles,
    stepFiles,
    stepOpenFiles,
    stepOpenFiles,
    stepLate,
  }

  /// `property` of the call that returned in the last step, if one did.
  def ofLatest(property: (Call, Outcome) => bool): bool =
    match latest {
      | Nobody => true
      | Client(c) => ofObservation(last.get(c), property)
    }

  def ofObservation(observation: Observation, property: (Call, Outcome) => bool): bool =
    match observation {
      | Nothing => true
      | Observed(o) => property(o.call, o.outcome)
    }

  def inSegment(segment: Segment): Set[Key] = lives.keys().filter(k => k.segment == segment)

  def unchanged(segment: Segment): bool =
    inSegment(segment).forall(k => has(k) implies objects.get(k).content == lives.get(k).original)

  /// G-1. One create of a file returns `Ok` until the file is deleted.
  invariant createIsExclusive = inSegment(Data).forall(k => lives.get(k).confirmed <= 1)

  /// G-3. A file keeps the content it was created with. G-1 does not imply it: a late create could
  /// replace a file although no second create ever returned `Ok`.
  invariant filesNeverChange = unchanged(Data)

  /// G-4. A write that returned `Ok` is seen by every later read and listing.
  invariant writesStayVisible = and {
    confirmedKeys.forall(has),
    ofLatest((call, outcome) => match outcome {
      | NotFound => match call {
        | Entry(k) => not(confirmedKeys.contains(k))
        | Open(k) => not(confirmedKeys.contains(k))
        // A read is of the file as it was opened.
        | Read(k) => not(confirmedKeys.contains(k) and stillOpen(k))
        | _ => true
      }
      | Keys(found) => match call {
        | Seqs(g) =>
          confirmedKeys.filter(k => k.group == g and k.segment == Meta).subseteq(found)
        | _ => true
      }
      | _ => true
    }),
  }

  /// G-5. A deleted file is gone, also for a client that has it open.
  invariant deletedFilesAreGone = ofLatest((call, outcome) => match call {
    | Delete(k) => outcome == Done implies not(has(k))
    | Open(k) => outcome == Done implies has(k)
    | Read(k) => outcome != NotFound implies stillOpen(k)
    | _ => true
  })

  /// A client has the object that is at `key` now open, and not an earlier one. It does not ask the
  /// store's versions, or it could not see that they fail to tell two objects apart.
  def stillOpen(key: Key): bool = match latest {
    | Nobody => false
    | Client(c) => opened(c).exists(h =>
        h.key == key and has(key) and versions.get(key) == h.nth)
  }

  /// L-1. One publish of a number returns `Ok` until the entry is retired.
  invariant publishIsExclusive = inSegment(Meta).forall(k => lives.get(k).confirmed <= 1)

  /// L-2. An entry keeps the content it was published with. L-1 does not imply it, as in G-3.
  invariant entriesNeverChange = unchanged(Meta)

  // One observation for each action: it is seen in a trace that took the action.

  observation createOkSeen = taken.tag == "createOk"
  observation createExistsSeen = taken.tag == "createExists"
  observation createLostReplySeen = taken.tag == "createLostReply"
  observation createFailedSeen = taken.tag == "createFailed"
  observation createLateSeen = taken.tag == "createLate"
  observation publishOkSeen = taken.tag == "publishOk"
  observation publishTakenSeen = taken.tag == "publishTaken"
  observation publishLostReplySeen = taken.tag == "publishLostReply"
  observation publishFailedSeen = taken.tag == "publishFailed"
  observation publishLateSeen = taken.tag == "publishLate"
  observation deleteOkSeen = taken.tag == "deleteOk"
  observation deleteLostReplySeen = taken.tag == "deleteLostReply"
  observation deleteFailedSeen = taken.tag == "deleteFailed"
  observation deleteLateSeen = taken.tag == "deleteLate"
  observation retireOkSeen = taken.tag == "retireOk"
  observation retireLostReplySeen = taken.tag == "retireLostReply"
  observation retireFailedSeen = taken.tag == "retireFailed"
  observation retireLateSeen = taken.tag == "retireLate"
  observation entryOkSeen = taken.tag == "entryOk"
  observation entryNotFoundSeen = taken.tag == "entryNotFound"
  observation openOkSeen = taken.tag == "openOk"
  observation openNotFoundSeen = taken.tag == "openNotFound"
  observation readOkSeen = taken.tag == "readOk"
  observation readNotFoundSeen = taken.tag == "readNotFound"
  observation seqsOkSeen = taken.tag == "seqsOk"
  observation landLateSeen = taken.tag == "landLate"
  observation landLateRefusedSeen = taken.tag == "landLateRefused"
  observation landLateRemovalSeen = taken.tag == "landLateRemoval"
  observation restartSeen = taken.tag == "restart"
}

/// The entries of one group, small enough to visit every state: three clients and one number.
/// `just verify-spec` does.
module file_store_entries {
  import file_store(
    ATOMIC_CREATE = true, CONSISTENT_READ = true, CONSISTENT_LIST = true,
    DISTINCT_VERSIONS = true,
    CLIENTS = Set(1, 2, 3), GROUPS = Set(1), SEQS = Set(1), FILES = Set(),
    MAX_VERSIONS = 2, MAX_IN_FLIGHT = 1
  ).*
}

/// The files of one group, small enough to visit every state: three clients and one file.
/// `just verify-spec` does.
module file_store_files {
  import file_store(
    ATOMIC_CREATE = true, CONSISTENT_READ = true, CONSISTENT_LIST = true,
    DISTINCT_VERSIONS = true,
    CLIENTS = Set(1, 2, 3), GROUPS = Set(1), SEQS = Set(), FILES = Set(1),
    MAX_VERSIONS = 2, MAX_IN_FLIGHT = 1
  ).*
}
