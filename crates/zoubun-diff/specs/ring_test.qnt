/// Fixed scenarios of `ring.qnt`. `ring_test` holds those that are replayed on the real ring, and it
/// is the instance whose traces are sampled and replayed. The modules after it are the instances of
/// which every state is checked, and the ring without the rule that keeps orphans.
module trees {
  /// Two branches that share their first entry, three deep.
  pure val TWO_BRANCHES: Set[List[int]] = Set([1], [1, 1], [1, 1, 1], [1, 2], [1, 2, 1])

  /// Two entries can follow each one, three deep.
  pure val BINARY: Set[List[int]] = Set(
    [1], [2],
    [1, 1], [1, 2], [2, 1], [2, 2],
    [1, 1, 1], [1, 1, 2], [1, 2, 1], [1, 2, 2], [2, 1, 1], [2, 1, 2], [2, 2, 1], [2, 2, 2],
  )
}

module ring_test {
  import trees.*
  import ring(
    LENGTH = 4, READERS = Set(1, 2), TREE = BINARY, WRITES = 12, ORPHANS_ARE_KEPT = true
  ).* from "./ring"

  /// The steps of `step`, with few that change what the others can do for good: with many, most
  /// traces lose a reader before there is something to take back.
  action weightedStep: bool = {
    nondet link = TREE.oneOf()
    nondet id = READERS.oneOf()
    nondet rare = 1.to(30).oneOf()
    any {
      appendNext(link),
      fork,
      writeLeft,
      all { rare <= 4, settle(link) },
      drain(id),
      all { rare == 1, cancel(id) },
    }
  }

  /// The replacement of a delivered entry is known to be final before it is stored. The entry that
  /// it replaces stays in its slot until the reader took it back.
  run finalReplacementTest = init
    .then(cancel(2))
    .then(appendNext([1])).then(appendNext([1, 1]))
    .then(drain(1)).then(drain(1)).then(drain(1))
    .then(settle([1, 2, 1]))
    .expect(holds and ring.held != None)
    .then(replace([1, 2, 1], 2)).then(writeLeft)
    .expect(holds and ring.anchor.link == [])
    .then(writeLeft)
    .expect(holds and ring.anchor.link == [1, 2, 1] and isKept(ring, 2))
    .then(drain(1))
    .expect(holds and retracted == Set(2) and not(isKept(ring, 2)))
    .then(drain(1))
    .expect(holds and given.output.length() == 2)

  /// Two replacements overtake a reader. It is given what the first one replaced only to take it
  /// back, and then takes back the replacement.
  run slowReaderTest = init
    .then(appendNext([1])).then(appendNext([1, 1]))
    .then(drain(1)).then(drain(1)).then(drain(1))
    .then(drain(2)).then(drain(2))
    .then(replace([1, 2], 1)).then(writeLeft)
    .then(drain(1))
    .expect(holds and retracted == Set(2))
    // The next entry needs the slot of the start entry, which both have read.
    .then(replace([2], 1)).then(writeLeft)
    .then(drain(1))
    .expect(holds and retracted == Set(1, 3))
    // The one after it needs the slot of [1], which the second reader has still to take back.
    .expect(not(hasRoom(ring)))
    .then(drain(2))
    .expect(holds and retracted == Set())
    .then(drain(2))
    .expect(holds and retracted == Set(2) and not(hasRoom(ring)))
    .then(drain(2))
    .expect(holds and retracted == Set(1, 3) and hasRoom(ring))

  /// The first entry needs the slot of an entry that it replaces.
  run refusedTest = init
    .then(appendNext([1])).then(appendNext([1, 1])).then(appendNext([1, 1, 1]))
    .then(drain(1)).then(drain(2))
    .then(replace([1, 1, 2], 1)).then(writeLeft)
    .then(refuse([2], 1))
    .expect(holds and ring.generation == 1)
    .then(drain(1))
    .expect(holds and retracted == Set())

  /// A branch that was replaced returns, and is written again.
  run returningBranchTest = init
    .then(appendNext([1]))
    .then(drain(1)).then(drain(1))
    .then(replace([2], 1)).then(writeLeft)
    .then(replace([1], 1)).then(writeLeft)
    .then(drain(1)).expect(holds and retracted == Set(1))
    .then(drain(1)).expect(holds and retracted == Set(2) and nets.get(1) == [1, 0, 0, 1])
}

module three_slots {
  import trees.*
  import ring(
    LENGTH = 3, READERS = Set(1, 2), TREE = TWO_BRANCHES, WRITES = 5, ORPHANS_ARE_KEPT = true
  ).* from "./ring"
}

module four_slots {
  import trees.*
  import ring(
    LENGTH = 4, READERS = Set(1, 2), TREE = TWO_BRANCHES, WRITES = 5, ORPHANS_ARE_KEPT = true
  ).* from "./ring"
}

/// Finality frees a slot as soon as it was read, also that of an orphan.
module without_kept_orphans {
  import trees.*
  import ring(
    LENGTH = 4, READERS = Set(1), TREE = TWO_BRANCHES, WRITES = 4, ORPHANS_ARE_KEPT = false
  ).* from "./ring"

  /// The replacement is final when it is stored, so the entry that it replaces is dropped, and the
  /// reader cannot take it back.
  run finalReplacementTest = init
    .then(appendNext([1])).then(appendNext([1, 1]))
    .then(drain(1)).then(drain(1)).then(drain(1))
    .then(settle([1, 2, 1]))
    .then(replace([1, 2, 1], 2)).then(writeLeft).then(writeLeft)
    .expect(not(neverOverwriteNeeded) and boundaryIsBranch)
    .then(drain(1))
    .expect(not(boundaryIsBranch) and retracted == Set() and nets.get(1) == [1, 1, 1, 1, 0])
}
