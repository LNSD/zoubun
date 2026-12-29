/// Fixed scenarios of `table_manager.qnt`. `table_manager_test` holds those that are replayed on the
/// protocol core. It is the instance whose traces are sampled and replayed: three claimants at once
/// and eight over time, three names, four failed requests. Each module after it switches off one
/// promise of the object store, and shows the invariants that break or that none does.
module table_manager_test {
  import table_manager(
    CLAIMANTS = Set(1, 2, 3), NAMES = Set(1, 2, 3), MAX_CLAIMS = 8, MAX_FAULTS = 4,
    ATOMIC_CREATE = true, CONSISTENT_READ = true, CONSISTENT_LIST = true,
    DISTINCT_VERSIONS = true
  ).* from "./table_manager"

  /// Every invariant. `quint test` checks none by itself.
  def holds: bool = and { namesAreUnique, groupsAreUnique, toldIsRegistered }

  def holdsGroup(c: int, group: int): bool = claimants.get(c).phase == Holding(group)

  /// The entry was written and the reply lost. The claimant finds its own entry.
  run lostReplyTest = init
    .then(claim(1, 1)).then(readLog(1))
    .then(publishUnclear(1, LostReply)).then(readBack(1))
    .expect(holds and holdsGroup(1, 1) and tables.length() == 1)

  /// The entry reads as absent, so the claimant publishes again, and meets its own late publish.
  run latePublishMeetsItselfTest = init
    .then(claim(1, 1)).then(readLog(1))
    .then(publishUnclear(1, Late)).then(readBack(1)).then(landEntry(1, 1))
    .then(publishUnclear(1, Taken)).then(readBack(1))
    .expect(holds and holdsGroup(1, 1) and tables.length() == 1)

  /// Two claimants want one name. The one that loses the number takes the group of the other.
  run oneNameTest = init
    .then(claim(1, 1)).then(claim(2, 1)).then(readLog(1)).then(readLog(2))
    .then(published(2)).then(publishUnclear(1, Taken)).then(readBack(1)).then(readLog(1))
    .expect(holds and holdsGroup(1, 2) and holdsGroup(2, 2) and tables.length() == 1)

  /// Two claimants want two names at one head. Both end registered, on different numbers.
  run twoNamesTest = init
    .then(claim(1, 1)).then(claim(2, 2)).then(readLog(1)).then(readLog(2))
    .then(published(2)).then(publishUnclear(1, Taken)).then(readBack(1)).then(readLog(1))
    .then(published(1))
    .expect(holds and holdsGroup(1, 1) and holdsGroup(2, 2) and tables.length() == 2)

  /// A claimant is lost with a publish in flight. It lands before the publish of the next one, which
  /// takes the group of the lost one.
  run publishLandsAfterCrashTest = init
    .then(claim(1, 1)).then(readLog(1)).then(publishUnclear(1, Late))
    .then(claim(1, 1)).then(readLog(1)).then(landEntry(1, 1))
    .then(publishUnclear(1, Taken)).then(readBack(1)).then(readLog(1))
    .expect(holds and holdsGroup(1, 1) and tables.length() == 1)

  /// The publish of a lost claimant comes after another has the number, and changes nothing.
  run latePublishRefusedTest = init
    .then(claim(1, 1)).then(readLog(1)).then(publishUnclear(1, Late))
    .then(claim(1, 1)).then(readLog(1)).then(published(1))
    .then(landEntryRefused(1, 1))
    .expect(holds and holdsGroup(1, 2) and tables.length() == 1)
}

/// The store without an atomic conditional create.
module without_atomic_create {
  import table_manager(
    CLAIMANTS = Set(1, 2), NAMES = Set(1, 2), MAX_CLAIMS = 2, MAX_FAULTS = 1,
    ATOMIC_CREATE = false, CONSISTENT_READ = true, CONSISTENT_LIST = true,
    DISTINCT_VERSIONS = true
  ).* from "./table_manager"

  /// A late publish replaces the entry of another, after its claimant took the next number: the
  /// other loses its name, and the claimant has two entries. R-1, R-2 and R-4 break.
  run latePublishReplacesTest = init
    .then(claim(1, 1)).then(readLog(1)).then(publishUnclear(1, Late))
    .then(claim(2, 2)).then(readLog(2)).then(published(2))
    .then(readBack(1)).then(readLog(1)).then(published(1))
    .expect(namesAreUnique and groupsAreUnique and toldIsRegistered)
    .then(landEntry(1, 1))
    .expect(not(namesAreUnique) and not(groupsAreUnique) and not(toldIsRegistered))
}

/// The store whose get can miss a write that has returned.
module without_consistent_read {
  import table_manager(
    CLAIMANTS = Set(1), NAMES = Set(1), MAX_CLAIMS = 1, MAX_FAULTS = 1,
    ATOMIC_CREATE = true, CONSISTENT_READ = false, CONSISTENT_LIST = true,
    DISTINCT_VERSIONS = true
  ).* from "./table_manager"

  /// The claimant can miss its own entry. It publishes again, is refused, and loses only time.
  run ownEntryIsMissedTest = init
    .then(claim(1, 1)).then(readLog(1))
    .then(publishUnclear(1, LostReply)).then(readBack(1))
    .expect(namesAreUnique and groupsAreUnique and toldIsRegistered)
}

/// The store whose listing can miss a write that has returned.
module without_consistent_list {
  import table_manager(
    CLAIMANTS = Set(1, 2), NAMES = Set(1), MAX_CLAIMS = 2, MAX_FAULTS = 0,
    ATOMIC_CREATE = true, CONSISTENT_READ = true, CONSISTENT_LIST = false,
    DISTINCT_VERSIONS = true
  ).* from "./table_manager"

  /// A claimant misses the entry of its name and wants the same number. The create refuses it, and
  /// it reads the log again.
  run entryIsMissedTest = init
    .then(claim(1, 1)).then(readLog(1)).then(published(1))
    .then(claim(2, 1)).then(readLogAs(2, Set())).then(publishUnclear(2, Taken)).then(readBack(2))
    .then(readLogAs(2, Set(entryKey(1))))
    .expect(claimants.get(2).phase == Holding(1))
    .expect(namesAreUnique and groupsAreUnique and toldIsRegistered)
}
