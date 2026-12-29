/// Under which promises of its store a writer of one `zoubun-table-zail` table may tell its caller
/// that a commit counts, when replies are lost, publishes land late, writers race for a number and are
/// replaced in the middle of a commit.
///
/// **Covers** what depends on the order of those events: the log on one object store, the publishes
/// in flight, the writers with what each waits for, and the producer, as the boundaries it reads to
/// and the commits it settles. An undo is the range of entries that it takes back.
///
/// **Leaves out** rows and files: a commit is ready to publish as soon as it is asked for. Also
/// encoding, Parquet, statistics and the schema; the creation of the table; reads that fail; and a
/// stale read while a table is opened, because `resume` and `undo` take the log as it is.
///
/// **Has no bound on retries.** The core publishes one entry again at most `MAX_RETRIES` times, which
/// is 5 (`src/protocol.rs`), and then reports the commit as unresolved. An instance has fewer faults
/// than that, but a get that may miss an entry can miss it any number of times here. So nothing here
/// says that a writer gets an answer in the end.
///
/// Of the invariants of a table, it states the two that depend on how writers, faults and the store's
/// promises interleave, Z-1 and Z-9, and that a commit that counted stays in the log. The model check
/// in `src/tests/check_commit.rs` holds these and the others on the shipped code, over a store that
/// keeps every promise: that named files exist (Z-2) and are named once (Z-3), that numbers have no
/// gap (Z-4), that `settled` does not decrease (Z-5) and is not undone (Z-6), that the rows sum to
/// the reference (Z-7), and that a writer names no file after another head than the one it knew (Z-8).
///
/// **Belongs to** `protocol::Committer` and `log::Log` in `crates/zoubun-table-zail`, and changes in
/// the same pull request as they do. `tests/quint-zail.rs` replays its traces on them.
///
/// A boundary is the list of blocks before it. Two blocks with one position are told apart by a
/// label, so a list also says on which fork it is.
module zail {
  import object_store.* from "../../zoubun-file-store/specs/object_store"
  export object_store.*

  /// Places for a writer. A writer that takes a place ends the one that was there.
  const WRITERS: Set[int]
  /// Forks of the producer's stream: below 10.
  const LABELS: Set[int]
  /// Bounds that make an instance finite: the highest entry, the writers over time, failed requests.
  const MAX_HEAD: int
  const MAX_OPENS: int
  const MAX_FAULTS: int

  type Boundary = List[int]

  type Undone = { from: int, to: int }

  type Commit = {
    // The number of the writer that wrote it.
    writer: int,
    start: Boundary,
    end: Boundary,
    settled: int,
    undoes: Option[Undone],
  }

  /// What a writer waits for. A commit is known by its content: see `commitOf`.
  type Phase =
    | Absent
    | Idle
    | Publishing(int)
    | ReadingBack(int)
    | Listing(int)
    // Another writer has the number, or a higher one. It must be opened again.
    | Conflicted

  type Writer = {
    // Its number: writers are counted in the order in which they opened the table.
    id: int,
    // The entry it goes on from.
    head: int,
    end: Boundary,
    settled: int,
    phase: Phase,
  }

  /// Why a request did not succeed: an entry has the number, or the request failed. One that failed
  /// was not applied, was applied, or may still be.
  type Fault = Taken | Unsent | LostReply | Late

  type Picks = {
    writer: Option[int],
    label: Option[int],
    settles: Option[bool],
    entry: Option[int],
    content: Option[int],
    fault: Option[Fault],
  }

  /// The commits that writers tried to publish, in the order in which their content was fixed.
  var attempts: List[Commit]
  var writers: int -> Writer
  /// How many writers opened the table.
  var opens: int
  /// How many requests failed.
  var faults: int
  /// The commits that a writer was told count, and the highest entry at that moment.
  var counted: int -> { content: int, highest: int }
  /// The name and the arguments of the last action, for the replay: `quint test` records none.
  var taken: { tag: str, value: Picks }

  pure val NO_PICKS: Picks = {
    writer: None, label: None, settles: None, entry: None, content: None, fault: None,
  }

  pure val NOBODY: Writer = { id: 0, head: 0, end: [], settled: 0, phase: Absent }

  pure def entryKey(seq: int): Key =
    { group: 1, segment: Meta, name: Numbered(seq), extension: "entry" }

  pure def numberOf(key: Key): int =
    match key.name {
      | Numbered(n) => n
      | Identified(n) => n
    }

  /// The entries, by their numbers. The content of entry 1, the creation, is 0.
  pure def logOf(store: Key -> Object): int -> int = {
    val seqs = store.keys().map(k => k.numberOf())
    seqs.mapBy(n => store.get(entryKey(n)).content)
  }

  pure def headOf(log: int -> int): int = log.keys().fold(1, (h, n) => if (n > h) n else h)

  /// The commit of entry `seq`. The creation is read as a commit that ends where the stream begins.
  pure def commitOf(tried: List[Commit], log: int -> int, seq: int): Commit =
    if (log.get(seq) == 0)
      { writer: 0, start: [], end: [], settled: 1, undoes: None }
    else tried[log.get(seq) - 1]

  /// The writer, once the commit that it wrote counts.
  pure def advanced(w: Writer, commit: Commit): Writer = {
    id: w.id, head: w.head + 1, end: commit.end, settled: commit.settled, phase: Idle,
  }

  action label(tag: str, value: Picks): bool = taken' = { tag: tag, value: value }

  pure def by(w: int): Picks = { ...NO_PICKS, writer: Some(w) }

  action init: bool = all {
    // The table was created.
    objects' = Map(entryKey(1) -> { content: 0, version: 1 }),
    versions' = Map(entryKey(1) -> 1),
    inFlight' = Map(),
    attempts' = [],
    writers' = WRITERS.mapBy(_ => NOBODY),
    opens' = 0,
    faults' = 0,
    counted' = Map(),
    taken' = { tag: "init", value: NO_PICKS },
  }

  action noFault: bool = faults' = faults

  action oneFault: bool = all { faults < MAX_FAULTS, faults' = faults + 1 }

  /// Nothing changes but the store, the writer `w` and its faults.
  action onlyWriter(w: int, after: Writer): bool = all {
    writers' = writers.set(w, after),
    attempts' = attempts,
    opens' = opens,
    counted' = counted,
  }

  /// The content of the commit is fixed, and the writer publishes it.
  action startsCommit(w: int, writer: Writer, commit: Commit): bool = all {
    writers' = writers.set(w, { ...writer, phase: Publishing(attempts.length() + 1) }),
    attempts' = attempts.append(commit),
    counted' = counted,
  }

  /// The writer at `w`, if any, is lost. Another reads the log and goes on from its head.
  action resume(w: int): bool = {
    val log = logOf(objects)
    val highest = headOf(log)
    val tip = commitOf(attempts, log, highest)
    all {
      opens < MAX_OPENS,
      untouched,
      writers' = writers.set(w, {
        id: opens + 1, head: highest, end: tip.end, settled: tip.settled, phase: Idle }),
      attempts' = attempts,
      opens' = opens + 1,
      counted' = counted,
      noFault,
      label("resume", by(w)),
    }
  }

  /// The same, from an entry below the head that is not below the settled one. The writer first
  /// takes back everything after it.
  action undo(w: int, entry: int): bool = {
    val log = logOf(objects)
    val highest = headOf(log)
    val tip = commitOf(attempts, log, highest)
    val writer = {
      id: opens + 1, head: highest, end: tip.end, settled: tip.settled, phase: Idle }
    all {
      opens < MAX_OPENS,
      highest < MAX_HEAD,
      tip.settled <= entry,
      entry < highest,
      untouched,
      startsCommit(w, writer, {
        writer: writer.id,
        start: writer.end,
        end: commitOf(attempts, log, entry).end,
        settled: writer.settled,
        undoes: Some({ from: entry + 1, to: highest }),
      }),
      opens' = opens + 1,
      noFault,
      label("undo", { ...by(w), entry: Some(entry) }),
    }
  }

  /// `Append` of the core, whose name is a built-in here.
  ///
  /// The producer hands over one block of the fork `l`, and may report it settled.
  action appendBatch(w: int, l: int, settles: bool): bool = {
    val writer = writers.get(w)
    all {
      writer.phase == Idle,
      writer.head < MAX_HEAD,
      untouched,
      startsCommit(w, writer, {
        writer: writer.id,
        start: writer.end,
        end: writer.end.append(l),
        settled: if (settles) writer.head + 1 else writer.settled,
        undoes: None,
      }),
      opens' = opens,
      noFault,
      label("appendBatch", { ...by(w), label: Some(l), settles: Some(settles) }),
    }
  }

  // The commit whose publish, read or listing the writer waits for. Empty if it waits for another
  // thing.

  pure def publishes(w: Writer): Set[int] = match w.phase {
    | Publishing(c) => Set(c)
    | _ => Set()
  }

  pure def readsBack(w: Writer): Set[int] = match w.phase {
    | ReadingBack(c) => Set(c)
    | _ => Set()
  }

  pure def lists(w: Writer): Set[int] = match w.phase {
    | Listing(c) => Set(c)
    | _ => Set()
  }

  action published(w: int): bool = {
    nondet commit = writers.get(w).publishes().oneOf()
    val writer = writers.get(w)
    all {
      putApplied(entryKey(writer.head + 1), commit),
      onlyWriter(w, { ...writer, phase: Listing(commit) }),
      noFault,
      label("published", by(w)),
    }
  }

  /// The entry was there before, or may have been written, or may still be. A request that finds an
  /// entry is answered, so nothing else can happen to it.
  action publishUnclear(w: int, fault: Fault): bool = {
    nondet commit = writers.get(w).publishes().oneOf()
    val writer = writers.get(w)
    val key = entryKey(writer.head + 1)
    all {
      has(key) == (fault == Taken),
      match fault {
        | Taken => putExists(key)
        | Unsent => putFailed
        | LostReply => putLostReply(key, commit)
        | Late => putLate(key, commit)
      },
      onlyWriter(w, { ...writer, phase: ReadingBack(commit) }),
      if (fault == Taken) noFault else oneFault,
      label("publishUnclear", { ...by(w), fault: Some(fault) }),
    }
  }

  /// The writer reads the entry that it tried to write.
  action readBack(w: int): bool = any { readBackAs(w, true), readBackAs(w, false) }

  /// The writer finds its own commit, that of another, or none. It publishes again only then.
  action readBackAs(w: int, found: bool): bool = {
    nondet commit = writers.get(w).readsBack().oneOf()
    val writer = writers.get(w)
    val key = entryKey(writer.head + 1)
    all {
      if (found) getFound(key, Always) else getNotFound(key, Always),
      onlyWriter(w, { ...writer, phase:
        if (not(found)) Publishing(commit)
        else if (objects.get(key).content == commit) Listing(commit)
        else Conflicted }),
      noFault,
      label("readBack", by(w)),
    }
  }

  /// The writer is given a list of the entries above its own.
  action listed(w: int): bool = {
    nondet above = listings(1, Meta, After(writers.get(w).head + 1)).oneOf()
    listedAs(w, above)
  }

  /// The commit counts only if the writer sees no entry above it.
  action listedAs(w: int, above: Set[Key]): bool = {
    nondet commit = writers.get(w).lists().oneOf()
    val writer = writers.get(w)
    val seq = writer.head + 1
    all {
      listComplete(1, Meta, After(seq), above),
      writers' = writers.set(w,
        if (above == Set()) advanced(writer, attempts[commit - 1])
        else { ...writer, phase: Conflicted }),
      counted' = if (above == Set())
        counted.put(seq, { content: commit, highest: headOf(logOf(objects)) })
        else counted,
      attempts' = attempts,
      opens' = opens,
      noFault,
      label("listed", by(w)),
    }
  }

  // What happens without a writer.

  action nobodyActs: bool = all {
    writers' = writers,
    attempts' = attempts,
    opens' = opens,
    counted' = counted,
    noFault,
  }

  action landEntry(seq: int, c: int): bool = all {
    landPut(entryKey(seq), c),
    nobodyActs,
    label("landEntry", { ...NO_PICKS, entry: Some(seq), content: Some(c) }),
  }

  action landEntryRefused(seq: int, c: int): bool = all {
    landPutRefused(entryKey(seq), c),
    nobodyActs,
    label("landEntryRefused", { ...NO_PICKS, entry: Some(seq), content: Some(c) }),
  }

  action stepLate: bool = {
    nondet effect = inFlight.keys().oneOf()
    match effect {
      | LateCreate(e) => any {
          landEntry(e.key.numberOf(), e.content),
          landEntryRefused(e.key.numberOf(), e.content),
        }
      | LateDelete(_) => all { false, untouched, nobodyActs, label("never", NO_PICKS) }
    }
  }

  action stepOpen: bool = {
    nondet w = WRITERS.oneOf()
    nondet entry = 1.to(MAX_HEAD).oneOf()
    any { resume(w), undo(w, entry) }
  }

  action stepAppend: bool = {
    nondet w = WRITERS.oneOf()
    nondet l = LABELS.oneOf()
    nondet settles = Set(true, false).oneOf()
    appendBatch(w, l, settles)
  }

  action stepPublish: bool = {
    nondet w = WRITERS.oneOf()
    nondet fault = Set(Taken, Unsent, LostReply, Late).oneOf()
    any { published(w), publishUnclear(w, fault), readBack(w), listed(w) }
  }

  action step: bool = any { stepOpen, stepAppend, stepPublish, stepLate }

  /// The same steps, for sampling: the simulator picks a branch at random, and with `step` most
  /// writers are replaced before they have committed anything.
  action weightedStep: bool = any {
    step, stepAppend, stepAppend, stepPublish, stepPublish, stepPublish,
  }

  def log: int -> int = logOf(objects)

  /// Every commit with its number.
  def commits: Set[{ seq: int, commit: Commit }] =
    log.keys().exclude(Set(1)).map(n => { seq: n, commit: commitOf(attempts, log, n) })

  /// Z-1. Entry 1 is the creation, and every commit starts where the entry before it ends.
  invariant isChain = log.get(1) == 0 and commits.forall(c =>
    log.keys().contains(c.seq - 1)
      and c.commit.start == commitOf(attempts, log, c.seq - 1).end)

  /// Z-9. A commit that counted was the highest entry when its writer listed.
  invariant isHighest = counted.keys().forall(seq => counted.get(seq).highest <= seq)

  /// A commit that a writer was told counts is still the entry at its number.
  invariant countedIsLogged = counted.keys().forall(seq =>
    log.keys().contains(seq) and log.get(seq) == counted.get(seq).content)

  // One observation for each action, and for what some of them can lead to.

  observation resumeSeen = taken.tag == "resume"
  observation undoSeen = taken.tag == "undo"
  observation appendBatchSeen = taken.tag == "appendBatch"
  observation publishedSeen = taken.tag == "published"
  observation publishUnclearSeen = taken.tag == "publishUnclear"
  observation numberTakenSeen = taken.value.fault == Some(Taken)
  observation readBackSeen = taken.tag == "readBack"
  observation listedSeen = taken.tag == "listed"
  observation landEntrySeen = taken.tag == "landEntry"
  observation landEntryRefusedSeen = taken.tag == "landEntryRefused"
  observation conflictSeen = WRITERS.exists(w => writers.get(w).phase == Conflicted)
  observation undoneSeen = commits.exists(c => c.commit.undoes != None)
  observation undoUndoneSeen = commits.exists(c => match c.commit.undoes {
    | None => false
    | Some(undone) => commits.exists(d =>
        undone.from <= d.seq and d.seq <= undone.to and d.commit.undoes != None)
  })
}
