/// What the ring of `zoubun-diff` promises its readers while its writer replaces what it wrote.
///
/// **Covers** what depends on the order of steps: replacements that overtake a slow reader, finality
/// that is known before the entry is stored, slots that are written again, a replacement stored in
/// parts, and readers that go away.
///
/// **Leaves out**
/// - The rows of an entry, how a reader or the writer waits, and how a chain is read.
/// - A replacement whose entries do not follow each other, because one call can show it.
/// - What the Rust types rule out: a second writer, or two owners of one reader; an entry that
///   changes after it is stored; a replacement after an entry that `find` did not return; a
///   retraction that differs from its insertion in more than the weight; a generation that moves in
///   another way than by a replacement; a replacement on a ring whose entries are all final; output
///   after the end.
///
/// **Belongs to** `ring::protocol::Ring` in `crates/zoubun-diff`, and changes in the same pull
/// request as the behaviour it covers. `tests/quint-ring.rs` replays its traces on it.
///
/// An entry is named by the labels from the start entry up to it, so two entries are the same only
/// if everything before them is. The start entry has no labels.
module ring {
  type Option[a] = Some(a) | None
  type Link = List[int]
  type Kind = Reported | Assumed

  /// The number of slots.
  const LENGTH: int
  const READERS: Set[int]
  /// The entries that the source can have, without the start one. With an entry, it has all those
  /// before it.
  const TREE: Set[Link]
  /// How many entries are written at most, the start entry not counted.
  const WRITES: int
  /// A slot is kept until every reader has met the generation that orphaned its entry.
  const ORPHANS_ARE_KEPT: bool

  type Entry = { link: Link, generation: int, orphanedBy: Option[int] }
  /// An entry that is or was the anchor.
  type Mark = { seq: int, link: Link, kind: Kind }
  type Reader =
    | Reading({ next: int, generation: int, released: Mark })
    | Cancelled

  type Ring = {
    // Every entry that there ever was. The place in the list is the sequence number.
    written: List[Entry],
    // The sequence number that each slot holds.
    slots: int -> Option[int],
    finality: int,
    generation: int,
    anchor: Mark,
    // The anchors that a reader has still to deliver, oldest first.
    undelivered: List[Mark],
    held: Option[Link],
    // What a replacement has still to write, oldest first.
    left: List[Link],
    readers: int -> Reader,
    // What the last step settled, and how many entries of a replacement were left then.
    settled: Option[{ seq: int, left: int }],
  }

  type Output =
    | Retract(int)
    | Insert(int)
    | Boundary({ closed: int, released: Mark })

  var ring: Ring
  /// The net weight of each entry at each reader.
  var nets: int -> List[int]
  /// What the last step gave to a reader.
  var given: { reader: int, output: List[Output] }
  /// The furthest that the finality cursor ever was.
  var furthest: int
  /// The name and the arguments of the last action, for the replay: `quint test` records no action.
  var taken: { tag: str, value: { reader: Option[int], link: Option[Link], count: Option[int] } }

  // Entries.

  pure def parentOf(link: Link): Link = link.slice(0, link.length() - 1)

  pure def isLive(entry: Entry): bool = entry.orphanedBy == None

  /// The entries from the start one up to `link`.
  pure def branchOf(link: Link): List[Link] =
    range(0, link.length() + 1).foldl(List(), (branch, depth) => branch.append(link.slice(0, depth)))

  // The ring.

  pure def writeCursor(r: Ring): int = r.written.length()

  pure def isKept(r: Ring, seq: int): bool = r.slots.get(seq % LENGTH) == Some(seq)

  /// The live entries that can still be replaced.
  pure def revisable(r: Ring): Set[int] =
    r.written.indices().filter(seq =>
      seq >= r.finality and isKept(r, seq) and isLive(r.written[seq]))

  /// The newest live entry, or the anchor.
  pure def newest(r: Ring): int =
    revisable(r).fold(r.anchor.seq, (a, b) => if (a > b) a else b)

  /// The one rule for keeping a slot.
  pure def isNeeded(r: Ring, seq: int): bool = r.readers.keys().exists(id =>
    match r.readers.get(id) {
      | Cancelled => false
      | Reading(reader) => or {
          reader.next <= seq,
          and {
            ORPHANS_ARE_KEPT,
            match r.written[seq].orphanedBy {
              | Some(generation) => reader.generation < generation
              | None => false
            },
          },
        }
    })

  pure def hasRoom(r: Ring): bool =
    match r.slots.get(writeCursor(r) % LENGTH) {
      | None => true
      | Some(seq) => not(isNeeded(r, seq))
    }

  pure def nextOf(reader: Reader): Set[int] =
    match reader {
      | Reading(cursor) => Set(cursor.next)
      | Cancelled => Set()
    }

  /// Frees each slot that finality passed and no reader needs.
  pure def letGo(r: Ring): Ring = {
    val unread = r.readers.keys().map(id => nextOf(r.readers.get(id))).flatten()
    {
      ...r,
      slots: r.slots.keys().mapBy(index =>
        match r.slots.get(index) {
          | None => None
          | Some(seq) => if (seq < r.finality and not(isNeeded(r, seq))) None else Some(seq)
        }),
      undelivered: r.undelivered.select(mark => unread == Set() or unread.exists(n => mark.seq >= n)),
    }
  }

  /// Makes a live entry the anchor.
  pure def pass(r: Ring, seq: int, kind: Kind): Ring = {
    val mark = { seq: seq, link: r.written[seq].link, kind: kind }
    val behind = r.readers.keys().exists(id => nextOf(r.readers.get(id)).exists(n => n <= seq))
    {
      ...r,
      finality: seq + 1,
      anchor: mark,
      undelivered: if (behind) r.undelivered.append(mark) else r.undelivered,
      readers: r.readers.keys().mapBy(id =>
        match r.readers.get(id) {
          | Cancelled => Cancelled
          | Reading(reader) =>
              Reading(if (reader.next > seq) { ...reader, released: mark } else reader)
        }),
    }
  }

  /// Settles what is held, if it is stored live and nothing is left to write.
  pure def applyHeld(r: Ring): Ring =
    match r.held {
      | None => r
      | Some(link) => {
          val stored = revisable(r).filter(seq => r.written[seq].link == link)
          if (r.left.length() > 0 or stored == Set()) r else {
            val seq = stored.fold(0, (a, b) => if (a > b) a else b)
            letGo({
              ...pass(r, seq, Reported),
              held: None,
              settled: Some({ seq: seq, left: r.left.length() }),
            })
          }
        }
    }

  /// Lets finality pass the entry in the slot that is needed next.
  pure def slide(r: Ring): Ring =
    match r.slots.get(writeCursor(r) % LENGTH) {
      | None => r
      | Some(seq) =>
          if (isLive(r.written[seq])) pass(r, seq, Assumed) else { ...r, finality: seq + 1 }
    }

  /// Writes an entry into a slot that has room.
  pure def store(r: Ring, link: Link): Ring = {
    val slid = slide(r)
    val seq = writeCursor(r)
    applyHeld({
      ...slid,
      written: r.written.append({ link: link, generation: r.generation, orphanedBy: None }),
      slots: slid.slots.set(seq % LENGTH, Some(seq)),
    })
  }

  /// The live entry or the anchor that `link` follows.
  pure def find(r: Ring, link: Link): Set[int] =
    revisable(r).union(Set(r.anchor.seq)).filter(seq => r.written[seq].link == parentOf(link))

  /// The last `count` entries up to `link`, oldest first.
  pure def suffix(link: Link, count: int): List[Link] =
    branchOf(link).slice(link.length() + 1 - count, link.length() + 1)

  /// Whether the first entry of a replacement needs the slot of an entry that it orphans.
  pure def isOutOfReach(r: Ring, parent: int): bool =
    match r.slots.get(writeCursor(r) % LENGTH) {
      | None => false
      | Some(seq) => isLive(r.written[seq]) and seq > parent
    }

  pure def orphan(r: Ring, parent: int): Ring = {
    val live = revisable(r)
    val generation = r.generation + 1
    {
      ...r,
      generation: generation,
      written: r.written.indices().fold(r.written, (written, seq) =>
        if (seq > parent and live.contains(seq))
          written.replaceAt(seq, { ...written[seq], orphanedBy: Some(generation) })
        else written),
    }
  }

  /// What a reader takes back before `target`: from the last entry it read through parents, newest
  /// first, until one that has the parent of `target`.
  pure def rewind(r: Ring, first: int, target: Link): List[int] = {
    val from = { wanted: r.written[first - 1].link, found: List(), done: false }
    range(0, first).foldl(from, (walk, i) => {
      val seq = first - 1 - i
      if (walk.done or not(isKept(r, seq)) or r.written[seq].link != walk.wanted) walk else {
        wanted: parentOf(walk.wanted),
        found: walk.found.append(seq),
        done: parentOf(walk.wanted) == parentOf(target),
      }
    }).found
  }

  /// All that a reader gets from its next entry.
  pure def outputOf(r: Ring, seq: int, generation: int, released: Mark): List[Output] = {
    val entry = r.written[seq]
    val back = if (entry.generation == generation) List() else rewind(r, seq, entry.link)
    val marks = r.undelivered.select(mark => mark.seq == seq)
    val mark = if (marks.length() > 0) marks[0] else released
    back.foldl(List(), (output, old) => output.append(Retract(old)))
      .append(Insert(seq))
      .append(Boundary({ closed: seq, released: mark }))
  }

  pure def weightOf(output: Output, seq: int): int =
    match output {
      | Retract(s) => if (s == seq) -1 else 0
      | Insert(s) => if (s == seq) 1 else 0
      | Boundary(_) => 0
    }

  pure def add(net: List[int], output: List[Output]): List[int] =
    range(0, net.length()).foldl(List(), (sum, seq) =>
      sum.append(output.foldl(net[seq], (weight, o) => weight + weightOf(o, seq))))

  pure def releasedIn(output: List[Output], before: Mark): Mark =
    output.foldl(before, (mark, o) =>
      match o {
        | Boundary(boundary) => boundary.released
        | Retract(_) => mark
        | Insert(_) => mark
      })

  // The steps.

  action label(tag: str, reader: Option[int], link: Option[Link], count: Option[int]): bool =
    taken' = { tag: tag, value: { reader: reader, link: link, count: count } }

  action init: bool = {
    val start = { seq: 0, link: List(), kind: Reported }
    all {
      ring' = {
        written: [{ link: List(), generation: 0, orphanedBy: None }],
        slots: 0.to(LENGTH - 1).mapBy(index => if (index == 0) Some(0) else None),
        finality: 1,
        generation: 0,
        anchor: start,
        undelivered: List(),
        held: None,
        left: List(),
        readers: READERS.mapBy(_ => Reading({ next: 0, generation: 0, released: start })),
        settled: None,
      },
      nets' = READERS.mapBy(_ => [0]),
      given' = { reader: 0, output: List() },
      furthest' = 1,
      // Not `label`: TLA+ takes no action that is used both here and in a step.
      taken' = { tag: "init", value: { reader: None, link: None, count: None } },
    }
  }

  /// What every step of the writer has in common.
  action become(after: Ring): bool = all {
    ring' = after,
    nets' = nets.keys().mapBy(id =>
      if (after.written.length() > nets.get(id).length()) nets.get(id).append(0) else nets.get(id)),
    given' = { reader: 0, output: List() },
    furthest' = if (after.finality > furthest) after.finality else furthest,
  }

  def unsettled: Ring = { ...ring, settled: None }
  def budget: int = WRITES + 1 - ring.written.length() - ring.left.length()

  /// `Ring::append`, whose name is taken in Quint.
  action appendNext(link: Link): bool = all {
    ring.left == List(),
    budget > 0,
    parentOf(link) == ring.written[newest(ring)].link,
    hasRoom(ring),
    become(store(unsettled, link)),
    label("appendNext", None, Some(link), None),
  }

  def forksAt(link: Link, count: int): bool = and {
    ring.left == List(),
    count <= link.length(),
    count <= budget,
    find(ring, suffix(link, count)[0]).exists(parent => parent != newest(ring)),
  }

  def forkPoint(link: Link, count: int): int =
    find(ring, suffix(link, count)[0]).fold(0, (a, b) => if (a > b) a else b)

  /// Replaces what comes after a live entry with the last `count` entries up to `link`.
  action replace(link: Link, count: int): bool = all {
    forksAt(link, count),
    not(isOutOfReach(ring, forkPoint(link, count))),
    become({ ...orphan(unsettled, forkPoint(link, count)), left: suffix(link, count) }),
    label("replace", None, Some(link), Some(count)),
  }

  action refuse(link: Link, count: int): bool = all {
    forksAt(link, count),
    isOutOfReach(ring, forkPoint(link, count)),
    become(unsettled),
    label("refuse", None, Some(link), Some(count)),
  }

  action writeLeft: bool = all {
    ring.left != List(),
    hasRoom(ring),
    become(store({ ...unsettled, left: ring.left.tail() }, ring.left.head())),
    label("writeLeft", None, None, None),
  }

  /// Something says that `link` is final, at any time.
  action settle(link: Link): bool = all {
    become(applyHeld({ ...unsettled, held: Some(link) })),
    label("settle", None, Some(link), None),
  }

  action drain(id: int): bool = {
    val reader = match ring.readers.get(id) {
      | Reading(cursor) => cursor
      | Cancelled => { next: writeCursor(ring), generation: 0, released: ring.anchor }
    }
    all {
      reader.next < writeCursor(ring),
      val output = outputOf(ring, reader.next, reader.generation, reader.released)
      all {
        ring' = letGo({
          ...unsettled,
          readers: ring.readers.set(id, Reading({
            next: reader.next + 1,
            generation: ring.written[reader.next].generation,
            released: releasedIn(output, reader.released),
          })),
        }),
        nets' = nets.set(id, add(nets.get(id), output)),
        given' = { reader: id, output: output },
      },
      furthest' = furthest,
      label("drain", Some(id), None, None),
    }
  }

  /// A reader goes away. The last one stays, because the writer ends with it.
  action cancel(id: int): bool = all {
    ring.readers.get(id) != Cancelled,
    READERS.exists(other => other != id and ring.readers.get(other) != Cancelled),
    become(letGo({ ...unsettled, readers: ring.readers.set(id, Cancelled) })),
    label("cancel", Some(id), None, None),
  }

  /// Goes to another branch, or fails to.
  action fork: bool = {
    nondet link = TREE.oneOf()
    nondet count = 1.to(link.length()).oneOf()
    any { replace(link, count), refuse(link, count) }
  }

  // Each choice is made only for the steps that it matters to, or a checker visits the same state
  // once for each value.
  action step: bool = any {
    { nondet link = TREE.oneOf() any { appendNext(link), settle(link) } },
    fork,
    writeLeft,
    { nondet id = READERS.oneOf() any { drain(id), cancel(id) } },
  }

  // What must hold. The names are those of `ring::invariants`.

  def outputs: Set[int] = given.output.indices()

  def isRetract(i: int): bool =
    match given.output[i] { | Retract(_) => true | Insert(_) => false | Boundary(_) => false }

  def isInsert(i: int): bool =
    match given.output[i] { | Insert(_) => true | Retract(_) => false | Boundary(_) => false }

  /// The entry that an item is about.
  def seqOf(i: int): int =
    match given.output[i] {
      | Retract(seq) => seq
      | Insert(seq) => seq
      | Boundary(boundary) => boundary.closed
    }

  def retracted: Set[int] = outputs.filter(i => isRetract(i)).map(i => seqOf(i))

  /// A reader's net weight for any entry is 0 or 1.
  invariant weightInRange = READERS.forall(id =>
    nets.get(id).indices().forall(seq => nets.get(id)[seq].in(Set(0, 1))))

  /// A retraction is emitted only for an entry whose net is 1 at that reader.
  invariant retractAfterInsert = outputs.filter(i => isRetract(i)).forall(i => {
    // What was given from this item on is taken off the net after the step.
    val since = given.output.slice(i, given.output.length())
    val net = nets.get(given.reader)[seqOf(i)]
    since.foldl(net, (weight, o) => weight - weightOf(o, seqOf(i))) == 1
  })

  /// Right after a boundary, the reader's net is the branch that ends at the closed entry.
  invariant boundaryIsBranch = given.output == List() or {
    val net = nets.get(given.reader)
    val held = range(0, net.length()).select(seq => net[seq] != 0)
    val closed = seqOf(given.output.length() - 1)
    held.foldl(List(), (links, seq) => links.append(ring.written[seq].link)) ==
      branchOf(ring.written[closed].link)
  }

  /// Retractions newest first, then one insert, then one boundary that closes it.
  invariant rewindOrder = given.output == List() or {
    val last = given.output.length() - 1
    and {
      last >= 1,
      not(isRetract(last)) and not(isInsert(last)),
      isInsert(last - 1),
      seqOf(last) == seqOf(last - 1),
      0.to(last - 2).forall(i => isRetract(i)),
      0.to(last - 3).forall(i => seqOf(i) > seqOf(i + 1)),
    }
  }

  /// No slot is let go while a reader has not read it, or has not met the generation that
  /// orphaned it.
  invariant neverOverwriteNeeded =
    ring.written.indices().filter(seq => not(isKept(ring, seq))).forall(seq =>
      READERS.forall(id =>
        match ring.readers.get(id) {
          | Cancelled => true
          | Reading(reader) => and {
              reader.next > seq,
              match ring.written[seq].orphanedBy {
                | Some(generation) => reader.generation >= generation
                | None => true
              },
            }
        }))

  /// Of the entries with one identity, only the newest can be live.
  invariant oneLivePerIdentity = ring.written.indices().forall(old =>
    ring.written.indices().forall(new =>
      (old < new and ring.written[old].link == ring.written[new].link) implies
        not(isLive(ring.written[old]))))

  /// The finality cursor never moves back, and nothing at or below the anchor on the live branch is
  /// retracted.
  invariant anchorMonotone = and {
    ring.finality == furthest,
    isLive(ring.written[ring.anchor.seq]),
    retracted.forall(seq => not(isLive(ring.written[seq]))),
  }

  /// `settle` applies only to a stored live entry with no replacement in progress.
  invariant settleWaits =
    match ring.settled {
      | None => true
      | Some(settled) => settled.left == 0 and isLive(ring.written[settled.seq])
    }

  /// Entries are orphaned and retracted only by a replacement that was taken.
  invariant noPartialWithdrawal = and {
    ring.written.indices().forall(seq =>
      match ring.written[seq].orphanedBy {
        | None => true
        | Some(generation) => or {
            ring.written.indices().exists(s => ring.written[s].generation == generation),
            ring.generation == generation and ring.left != List(),
          }
      }),
    retracted.forall(seq => outputs.filter(i => isInsert(i)).forall(i =>
      ring.written[seq].orphanedBy == Some(ring.written[seqOf(i)].generation))),
  }

  /// A released entry has net 1 at that reader.
  invariant releasedIsDelivered = outputs.forall(i =>
    match given.output[i] {
      | Boundary(boundary) => nets.get(given.reader)[boundary.released.seq] == 1
      | Retract(_) => true
      | Insert(_) => true
    })

  /// Once the readers have read all there is, the next entry has room. So a writer that waits always
  /// waits for a reader that can go on.
  invariant writerIsNeverStuck = or {
    hasRoom(ring),
    READERS.exists(id => nextOf(ring.readers.get(id)).exists(n => n < writeCursor(ring))),
  }

  invariant holds = and {
    weightInRange,
    retractAfterInsert,
    boundaryIsBranch,
    rewindOrder,
    neverOverwriteNeeded,
    oneLivePerIdentity,
    anchorMonotone,
    settleWaits,
    noPartialWithdrawal,
    releasedIsDelivered,
    writerIsNeverStuck,
  }

  observation appendNextSeen = taken.tag == "appendNext"
  observation replaceSeen = taken.tag == "replace"
  observation refuseSeen = taken.tag == "refuse"
  observation writeLeftSeen = taken.tag == "writeLeft"
  observation settleSeen = taken.tag == "settle"
  observation drainSeen = taken.tag == "drain"
  observation cancelSeen = taken.tag == "cancel"
  observation retractSeen = retracted != Set()
  observation slideSeen = ring.anchor.kind == Assumed
  observation settledSeen = ring.settled != None
  observation writerWaitsSeen = not(hasRoom(ring))
}
