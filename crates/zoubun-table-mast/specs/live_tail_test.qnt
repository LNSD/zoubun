/// Fixed scenarios of `live_tail.qnt`. `live_tail_test` holds those that are replayed on the real
/// tail, and it is the instance whose traces are sampled and replayed. The module after it takes
/// away what the chain promises and shows what is left.
module live_tail_test {
  import live_tail(FINALITY_HOLDS = true, LABELS = Set(1, 2), HEIGHT = 4).* from "./live_tail"

  /// Every invariant. `quint test` checks none by itself.
  def holds: bool = contentIsCanonical and readGoesOn and forgottenIsFinal

  /// A block is delivered with its boundary. Before the next poll, another fork replaces it and
  /// finalizes a block on top. The tail withdraws it before it goes on.
  run replacedAndFinalizedTest = init
    .then(mine(1))
    .then(poll).then(answerFinalized).then(answerBlock(1))
    .then(truncate(1)).then(mine(2)).then(mine(2)).then(finalize(2))
    .then(poll).then(answerFinalized).then(answerHash(1)).then(answerBlock(1))
    .expect(holds and reader.phase == Appended and reader.held == [[2]])
    .then(poll).then(answerFinalized).then(answerHash(1)).then(answerBlock(2))
    .expect(holds and reader.phase == Appended and reader.held == [[2], [2, 2]])

  /// The replacement comes after the comparison: the new block does not fit, and the poll delivers
  /// nothing. The next one starts from the comparison.
  run replacedUnderPollTest = init
    .then(mine(1))
    .then(poll).then(answerFinalized).then(answerBlock(1))
    .then(poll).then(answerFinalized).then(answerHash(1))
    .then(truncate(1)).then(mine(2)).then(mine(2)).then(finalize(2))
    .then(answerBlock(2))
    .expect(holds and reader.phase == Waiting and reader.held == [[1]])
    .then(poll).then(answerFinalized).then(answerHash(1)).then(answerBlock(1))
    .expect(holds and reader.phase == Appended and reader.held == [[2]])

  /// Finality passes the tail on the fork it delivered: nothing is withdrawn.
  run rapidFinalizationTest = init
    .then(mine(1))
    .then(poll).then(answerFinalized).then(answerBlock(1))
    .then(mine(1)).then(mine(1)).then(finalize(3))
    .then(poll).then(answerFinalized).then(answerHash(1)).then(answerBlock(2))
    .expect(holds and reader.settled == 1)
    .then(poll).then(answerFinalized).then(answerHash(2)).then(answerBlock(3))
    .expect(holds and reader.held == [[1], [1, 1], [1, 1, 1]])
    .then(poll).then(answerFinalized).then(answerHash(3)).then(answerBlock(4))
    .expect(holds and reader.phase == Waiting and reader.settled == 3)

  /// A poll that found a replaced block is given up. The next one finds it again.
  run abandonedPollTest = init
    .then(mine(1))
    .then(poll).then(answerFinalized).then(answerBlock(1))
    .then(truncate(1))
    .then(poll).then(answerFinalized).then(answerHash(1))
    .then(poll).then(answerFinalized).then(answerHash(1)).then(answerBlock(1))
    .expect(holds and reader.phase == Retracted and reader.held == [])
}

/// A chain that replaces a final block.
module without_finality {
  import live_tail(FINALITY_HOLDS = false, LABELS = Set(1, 2), HEIGHT = 4).* from "./live_tail"

  /// The tail has forgotten the block, so it cannot withdraw it. It ends the read, and delivers
  /// nothing on top.
  run finalBlockReplacedTest = init
    .then(mine(1)).then(finalize(1))
    .then(poll).then(answerFinalized).then(answerBlock(1))
    .then(poll).then(answerFinalized).then(answerHash(1)).then(answerBlock(2))
    .expect(reader.settled == 1 and readGoesOn)
    .then(truncate(1)).then(mine(2)).then(mine(2))
    .then(poll).then(answerFinalized).then(answerBlock(2))
    .expect(not(readGoesOn) and contentIsCanonical and reader.held == [[1]])
}
