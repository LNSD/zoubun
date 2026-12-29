/// Fixed scenarios of `file_store.qnt`. `file_store_test` holds those that are replayed on the real
/// `Vfs`, and it is the instance whose traces are sampled and replayed: three clients on two groups,
/// with two numbers and two files in each. Each module after it switches off one promise of the
/// object store and shows the invariant that breaks.
module file_store_test {
  import file_store(
    ATOMIC_CREATE = true, CONSISTENT_READ = true, CONSISTENT_LIST = true,
    DISTINCT_VERSIONS = true,
    CLIENTS = Set(1, 2, 3), GROUPS = Set(1, 2), SEQS = Set(1, 2), FILES = Set(1, 2),
    MAX_VERSIONS = 100, MAX_IN_FLIGHT = 4
  ).* from "./file_store"

  /// Every invariant. `quint test` checks none by itself.
  def holds: bool = and {
    createIsExclusive, filesNeverChange, writesStayVisible, deletedFilesAreGone, publishIsExclusive,
    entriesNeverChange,
  }

  /// Three clients publish one number. One wins, and the entry is the winner's.
  run publishRaceTest = init
    .then(publishOk(2, 1, 1))
    .then(publishTaken(1, 1, 1))
    .then(publishTaken(3, 1, 1))
    .then(entryOk(1, 1, 1))
    .expect(holds and last.get(1) == Observed({
      call: Entry(entryKey(1, 1)), outcome: Whole(contentOf(2, entryKey(1, 1))) }))

  /// A client whose own publish was applied, with the reply lost, is told that the number is taken.
  /// Only the content says that the entry is its own.
  run ownPublishTakenTest = init
    .then(publishLostReply(1, 1, 1))
    .then(publishTaken(1, 1, 1))
    .then(entryOk(1, 1, 1))
    .expect(holds and last.get(1) == Observed({
      call: Entry(entryKey(1, 1)), outcome: Whole(contentOf(1, entryKey(1, 1))) }))

  /// A publish fails, the number reads as absent, and the entry then appears.
  run publishLandsAfterAbsentTest = init
    .then(publishLate(1, 1, 1))
    .then(entryNotFound(2, 1, 1))
    .then(landLate(1, entryKey(1, 1)))
    .then(entryOk(2, 1, 1))
    .then(publishTaken(2, 1, 1))
    .expect(holds)

  /// A late publish that meets the entry of another client changes nothing.
  run lateMeetsWinnerTest = init
    .then(publishLate(1, 1, 1))
    .then(publishOk(2, 1, 1))
    .then(landLateRefused(1, entryKey(1, 1)))
    .then(entryOk(3, 1, 1))
    .expect(holds and last.get(3) == Observed({
      call: Entry(entryKey(1, 1)), outcome: Whole(contentOf(2, entryKey(1, 1))) }))

  /// A retired number is published again, by a client that was not the first.
  run publishAfterRetireTest = init
    .then(publishOk(1, 1, 1))
    .then(entryOk(3, 1, 1))
    .then(retireOk(1, 1, 1))
    .then(publishOk(2, 1, 1))
    .then(entryOk(3, 1, 1))
    .expect(holds and last.get(3) == Observed({
      call: Entry(entryKey(1, 1)), outcome: Whole(contentOf(2, entryKey(1, 1))) }))

  /// A late create lands after the delete of the file it lost to, and after a restart.
  run lateCreateAfterDeleteTest = init
    .then(createLate(1, 1, 1))
    .then(createOk(2, 1, 1))
    .then(deleteOk(2, 1, 1))
    .then(restart)
    .then(openNotFound(3, 1, 1))
    .then(landLate(1, fileKey(1, 1)))
    .then(openOk(3, 1, 1))
    .then(readOk(3, fileKey(1, 1), 2))
    .expect(holds)

  /// The same client creates the same bytes again. A reader of the first file is not given them.
  run staleHandleTest = init
    .then(createOk(1, 1, 1))
    .then(openOk(2, 1, 1))
    .then(readOk(2, fileKey(1, 1), 1))
    .then(deleteOk(1, 1, 1))
    .then(readNotFound(2, fileKey(1, 1), 1))
    .then(createOk(1, 1, 1))
    .then(readNotFound(2, fileKey(1, 1), 1))
    .then(openOk(2, 1, 1))
    .then(readOk(2, fileKey(1, 1), 2))
    .expect(holds)

  /// A late delete removes a file that was created after the delete had failed.
  run lateDeleteTest = init
    .then(createOk(1, 1, 1))
    .then(deleteLate(1, 1, 1))
    .then(createExists(2, 1, 1))
    .then(deleteLostReply(2, 1, 1))
    .then(createOk(2, 1, 1))
    .then(landLateRemoval(fileKey(1, 1)))
    .then(openNotFound(3, 1, 1))
    .expect(holds)
}

/// The store without an atomic conditional create.
module without_atomic_create {
  import file_store(
    ATOMIC_CREATE = false, CONSISTENT_READ = true, CONSISTENT_LIST = true,
    DISTINCT_VERSIONS = true,
    CLIENTS = Set(1, 2, 3), GROUPS = Set(1), SEQS = Set(1), FILES = Set(1),
    MAX_VERSIONS = 100, MAX_IN_FLIGHT = 1
  ).* from "./file_store"

  /// Two clients both hold the number: L-1 and L-2 break.
  run publishIsNotExclusiveTest = init
    .then(publishOk(1, 1, 1))
    .expect(publishIsExclusive and entriesNeverChange)
    .then(publishOk(2, 1, 1))
    .expect(not(publishIsExclusive) and not(entriesNeverChange))

  /// The same for a file: G-1 and G-3 break.
  run createIsNotExclusiveTest = init
    .then(createOk(1, 1, 1))
    .expect(createIsExclusive and filesNeverChange)
    .then(createOk(2, 1, 1))
    .expect(not(createIsExclusive) and not(filesNeverChange))

  /// A late publish replaces the entry of the only client that was told `Ok`: L-2 breaks, and L-1
  /// does not show it.
  run lateReplacesWinnerTest = init
    .then(publishLate(1, 1, 1))
    .then(publishOk(2, 1, 1))
    .then(landLate(1, entryKey(1, 1)))
    .expect(publishIsExclusive and not(entriesNeverChange))
}

/// The store whose get can miss a write that has returned.
module without_consistent_read {
  import file_store(
    ATOMIC_CREATE = true, CONSISTENT_READ = false, CONSISTENT_LIST = true,
    DISTINCT_VERSIONS = true,
    CLIENTS = Set(1, 2, 3), GROUPS = Set(1), SEQS = Set(1), FILES = Set(1),
    MAX_VERSIONS = 100, MAX_IN_FLIGHT = 1
  ).* from "./file_store"

  /// A published entry reads as absent: G-4 breaks.
  run entryIsMissedTest = init
    .then(publishOk(1, 1, 1))
    .expect(writesStayVisible)
    .then(entryNotFound(2, 1, 1))
    .expect(not(writesStayVisible))
}

/// The store whose listing can miss a write that has returned.
module without_consistent_list {
  import file_store(
    ATOMIC_CREATE = true, CONSISTENT_READ = true, CONSISTENT_LIST = false,
    DISTINCT_VERSIONS = true,
    CLIENTS = Set(1, 2, 3), GROUPS = Set(1), SEQS = Set(1), FILES = Set(1),
    MAX_VERSIONS = 100, MAX_IN_FLIGHT = 1
  ).* from "./file_store"

  /// A published entry is not listed: G-4 breaks.
  run listingMissesEntryTest = init
    .then(publishOk(1, 1, 1))
    .expect(writesStayVisible)
    .then(seqsOk(2, 1, Set()))
    .expect(not(writesStayVisible))
}

/// The store that cannot tell two objects at one key apart.
module without_distinct_versions {
  import file_store(
    ATOMIC_CREATE = true, CONSISTENT_READ = true, CONSISTENT_LIST = true,
    DISTINCT_VERSIONS = false,
    CLIENTS = Set(1, 2, 3), GROUPS = Set(1), SEQS = Set(1), FILES = Set(1),
    MAX_VERSIONS = 100, MAX_IN_FLIGHT = 1
  ).* from "./file_store"

  /// A file opened before a delete reads the bytes of the file that another client created after it:
  /// G-5 breaks, and nothing else shows it.
  run staleHandleReadsReplacementTest = init
    .then(createOk(1, 1, 1))
    .then(openOk(2, 1, 1))
    .then(deleteOk(1, 1, 1))
    .then(createOk(3, 1, 1))
    .expect(deletedFilesAreGone)
    .then(readOk(2, fileKey(1, 1), 1))
    .expect(and {
      last.get(2) == Observed({
        call: Read(fileKey(1, 1)), outcome: Whole(contentOf(3, fileKey(1, 1))) }),
      not(deletedFilesAreGone),
      createIsExclusive, filesNeverChange, writesStayVisible, publishIsExclusive,
      entriesNeverChange,
    })
}
