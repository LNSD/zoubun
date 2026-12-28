/// Fixed scenarios of `zail.qnt`. `zail_test` holds those that are replayed on the protocol core,
/// and one that shows Z-7 can break. It is the instance whose traces are sampled and replayed: three
/// writers at once and nine over time, five commits after the creation, four failed requests. Each
/// module after it switches off one promise of the object store, and shows the invariant that breaks
/// or that none does.
module zail_test {
  import zail(
    WRITERS = Set(1, 2, 3), LABELS = Set(1, 2), MAX_HEAD = 6, MAX_OPENS = 9, MAX_FAULTS = 4,
    ATOMIC_CREATE = true, CONSISTENT_READ = true, CONSISTENT_LIST = true
  ).* from "./zail"

  /// Every invariant. `quint test` checks none by itself.
  def holds: bool = and { isChain, sumsAgree, isHighest }

  /// The writer waits for the producer and goes on from this entry.
  def isIdleAt(w: int, seq: int): bool =
    writers.get(w).phase == Idle and writers.get(w).head == seq

  def isStopped(w: int): bool = writers.get(w).phase == Conflicted

  /// The writer commits a block without a fault.
  run adds(w: int, l: int, settles: bool): bool =
    appendBatch(w, l, settles).then(published(w)).then(listed(w))

  /// The entry was written and the reply lost. The writer finds its own commit, which counts.
  run lostReplyTest = init
    .then(resume(1)).then(appendBatch(1, 1, true))
    .then(publishUnclear(1, LostReply)).then(readBack(1)).then(listed(1))
    .expect(holds and isIdleAt(1, 2) and commits.size() == 1)
    .then(adds(1, 1, false))
    .expect(holds and isIdleAt(1, 3))

  /// The entry reads as absent, so the writer publishes again, and meets its own late publish.
  run latePublishMeetsItselfTest = init
    .then(resume(1)).then(appendBatch(1, 1, false))
    .then(publishUnclear(1, Late)).then(readBack(1)).then(landEntry(2, 1))
    .then(publishUnclear(1, Taken)).then(readBack(1)).then(listed(1))
    .expect(holds and isIdleAt(1, 2) and commits.size() == 1)

  /// A writer is lost with a publish in flight. The publish lands under the next writer, whose own
  /// commit does not count. The one after that goes on from the commit that landed.
  run publishLandsAfterCrashTest = init
    .then(resume(1)).then(appendBatch(1, 1, false))
    .then(publishUnclear(1, Late))
    .then(resume(1)).then(appendBatch(1, 2, false))
    .then(landEntry(2, 1))
    .then(publishUnclear(1, Taken)).then(readBack(1))
    .expect(holds and isStopped(1))
    .then(resume(1)).then(adds(1, 1, false))
    .expect(holds and isIdleAt(1, 3))

  /// The publish of a lost writer comes after another has the number, and changes nothing.
  run latePublishRefusedTest = init
    .then(resume(1)).then(appendBatch(1, 1, false))
    .then(publishUnclear(1, Late))
    .then(resume(2)).then(adds(2, 2, false))
    .then(landEntryRefused(2, 1))
    .then(adds(2, 2, false))
    .expect(holds and isIdleAt(2, 3))

  /// Two writers claim one number. The loser stops, and its commit is not in the log.
  run twoWritersTest = init
    .then(resume(1)).then(resume(2))
    .then(appendBatch(1, 1, false)).then(appendBatch(2, 1, false))
    .then(published(2)).then(publishUnclear(1, Taken))
    .then(readBack(1)).then(listed(2))
    .expect(holds and isStopped(1) and isIdleAt(2, 2))

  /// Another writer goes on from a commit before its own writer has listed. That writer is stopped,
  /// although its commit is in the log.
  run builtOnBeforeListedTest = init
    .then(resume(1)).then(appendBatch(1, 1, false)).then(published(1))
    .then(resume(2)).then(adds(2, 1, false))
    .then(listed(1))
    .expect(holds and isStopped(1) and isIdleAt(2, 3) and commits.size() == 2)

  /// The producer comes back on another fork. Two commits are taken back, the newest first.
  run undoTest = init
    .then(resume(1))
    .then(adds(1, 1, true)).then(adds(1, 1, false)).then(adds(1, 1, false))
    .then(undo(1, 2)).then(published(1)).then(listed(1))
    .expect(holds and isIdleAt(1, 5) and writers.get(1).end == [1])
    .then(adds(1, 2, false))
    .expect(holds and isIdleAt(1, 6) and writers.get(1).end == [1, 2])

  /// The fork that was taken back is the right one after all: the undo is undone.
  run undoUndoneTest = init
    .then(resume(1)).then(adds(1, 1, false)).then(adds(1, 1, false))
    .then(undo(1, 2)).then(published(1)).then(listed(1))
    .expect(holds and writers.get(1).end == [1])
    .then(undo(1, 3)).then(published(1)).then(listed(1))
    .expect(holds and isIdleAt(1, 5) and writers.get(1).end == [1, 1] and undoUndoneSeen)

  /// An undo is published, and its reply is lost along with its writer. The next one finds it done.
  run crashAfterUndoTest = init
    .then(resume(1)).then(adds(1, 1, false))
    .then(undo(1, 1)).then(publishUnclear(1, LostReply))
    .then(resume(1)).then(adds(1, 2, false))
    .expect(holds and isIdleAt(1, 4) and writers.get(1).end == [2])

  /// An undo that takes back one commit of two, which is no action of a writer: Z-7 breaks.
  run partialUndoTest = init
    .then(resume(1)).then(adds(1, 1, false)).then(adds(1, 1, false))
    .expect(holds)
    .then(undoAs(1, 1, [-21])).then(published(1))
    .expect(isChain and isHighest and not(sumsAgree))
}

/// The store without an atomic conditional create.
module without_atomic_create {
  import zail(
    WRITERS = Set(1, 2), LABELS = Set(1, 2), MAX_HEAD = 4, MAX_OPENS = 3, MAX_FAULTS = 1,
    ATOMIC_CREATE = false, CONSISTENT_READ = true, CONSISTENT_LIST = true
  ).* from "./zail"

  /// A late publish replaces a commit that counts and that another was built on: Z-1 breaks.
  run latePublishReplacesTest = init
    .then(resume(1)).then(appendBatch(1, 1, false))
    .then(publishUnclear(1, Late))
    .then(resume(2)).then(appendBatch(2, 2, false))
    .then(published(2)).then(listed(2))
    .then(appendBatch(2, 2, false)).then(published(2)).then(listed(2))
    .expect(isChain)
    .then(landEntry(2, 1))
    .expect(not(isChain))
}

/// The store whose get can miss a write that has returned.
module without_consistent_read {
  import zail(
    WRITERS = Set(1), LABELS = Set(1), MAX_HEAD = 3, MAX_OPENS = 1, MAX_FAULTS = 1,
    ATOMIC_CREATE = true, CONSISTENT_READ = false, CONSISTENT_LIST = true
  ).* from "./zail"

  /// The writer misses its own entry. It publishes again, is refused, and loses only time: the
  /// writer does not need this promise to read back. It needs it to read the log.
  run ownEntryIsMissedTest = init
    .then(resume(1)).then(appendBatch(1, 1, false))
    .then(publishUnclear(1, LostReply))
    .then(readBack(1))
    .expect(not(conflictSeen))
}

/// The store whose listing can miss a write that has returned.
module without_consistent_list {
  import zail(
    WRITERS = Set(1, 2), LABELS = Set(1), MAX_HEAD = 3, MAX_OPENS = 2, MAX_FAULTS = 0,
    ATOMIC_CREATE = true, CONSISTENT_READ = true, CONSISTENT_LIST = false
  ).* from "./zail"

  /// The writer does not see the entry above its own, and takes its commit to count: Z-9 breaks.
  run entryAboveIsMissedTest = init
    .then(resume(1)).then(appendBatch(1, 1, false)).then(published(1))
    .then(resume(2)).then(appendBatch(2, 1, false)).then(published(2))
    .expect(isHighest)
    .then(listedAs(1, Set()))
    .expect(not(isHighest))
}
