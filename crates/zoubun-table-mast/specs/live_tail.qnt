/// What the live tail of `zoubun-table-mast` promises while the chain it reads is replaced and
/// finalized between any two of its requests.
///
/// **Covers** what depends on the order of events: the three questions of a poll, the chain changing
/// between them, finality jumping ahead, and polls that are given up halfway.
///
/// **Leaves out** the rows of a block, because the tail never looks at them, how a failed request is
/// reported, and when a caller polls.
///
/// **Belongs to** `tail::Tail` in `crates/zoubun-table-mast`, and changes in the same pull request
/// as the behaviour it covers. `tests/quint-live-tail.rs` replays its traces on it.
///
/// A block is the list of labels from the first block up to it, so two blocks are equal only if
/// everything before them is. The first block has number 1.
module live_tail {
  type Option[a] = Some(a) | None
  type Block = List[int]

  /// The chain never replaces a final block.
  const FINALITY_HOLDS: bool
  const LABELS: Set[int]
  /// The most blocks the chain has at once.
  const HEIGHT: int

  type Phase =
    | Idle
    | AskedFinalized
    // The number of the block that is asked for.
    | AskedHash(int)
    | AskedBlock(int)
    // The poll is over. The first two are boundaries.
    | Appended
    | Retracted
    | Waiting
    | Ended

  type Reader = {
    // What was delivered and not retracted, oldest first.
    held: List[Block],
    // How many of those are final, and are no longer kept for a retraction.
    settled: int,
    phase: Phase,
  }

  /// The labels of the canonical blocks.
  var chain: List[int]
  /// How many blocks of the chain are final.
  var finalized: int
  var reader: Reader
  /// How many blocks the tail was told are final in this poll.
  var told: int
  /// The chain as it was at the answer that a boundary rests on.
  var compared: List[int]
  /// The name and the argument of the last action, for the replay: `quint test` records no action.
  var taken: { tag: str, value: { number: Option[int] } }

  /// The canonical block at a number that the chain has.
  pure def blockAt(labels: List[int], number: int): Block = labels.slice(0, number)

  pure def isCanonical(labels: List[int], block: Block): bool =
    block.length() <= labels.length() and blockAt(labels, block.length()) == block

  /// The question about the newest of the first `keep` blocks, or the one that follows it.
  pure def compare(t: Reader, keep: int): Phase =
    if (keep > t.settled) AskedHash(keep) else AskedBlock(keep + 1)

  pure def afterHash(t: Reader, labels: List[int], number: int): Reader = {
    val same = isCanonical(labels, t.held[number - 1])
    { ...t, phase: if (same) AskedBlock(number + 1) else compare(t, number - 1) }
  }

  /// The block at `number` was asked for, so the first `number - 1` blocks are what is left.
  pure def afterBlock(t: Reader, labels: List[int], final: int, number: int): Reader = {
    val keep = number - 1
    val found = labels.length() >= number
    val fits = keep == 0 or isCanonical(labels, t.held[keep - 1])
    if (found and not(fits)) {
      { ...t, phase: if (keep > t.settled) Waiting else Ended }
    } else {
      val left = t.held.slice(0, keep)
      val reached = if (final < keep) final else keep
      {
        held: if (found) left.append(blockAt(labels, number)) else left,
        settled: if (reached > t.settled) reached else t.settled,
        phase: if (found) Appended else if (keep < t.held.length()) Retracted else Waiting,
      }
    }
  }

  action label(tag: str, number: Option[int]): bool =
    taken' = { tag: tag, value: { number: number } }

  action init: bool = all {
    chain' = [],
    finalized' = 0,
    reader' = { held: [], settled: 0, phase: Idle },
    told' = 0,
    compared' = [],
    taken' = { tag: "init", value: { number: None } },
  }

  // The chain.

  action tailUntouched: bool = all { reader' = reader, told' = told, compared' = compared }

  action mine(l: int): bool = all {
    chain.length() < HEIGHT,
    chain' = chain.append(l),
    finalized' = finalized,
    tailUntouched,
    label("mine", Some(l)),
  }

  /// The block at `number` and those after it leave the chain.
  action truncate(number: int): bool = all {
    number <= chain.length(),
    FINALITY_HOLDS implies number > finalized,
    chain' = chain.slice(0, number - 1),
    finalized' = if (finalized < number) finalized else number - 1,
    tailUntouched,
    label("truncate", Some(number)),
  }

  action finalize(number: int): bool = all {
    number > finalized,
    number <= chain.length(),
    chain' = chain,
    finalized' = number,
    tailUntouched,
    label("finalize", Some(number)),
  }

  // The tail.

  action chainUntouched: bool = all { chain' = chain, finalized' = finalized }

  /// Starts a poll, and gives up one that is under way.
  action poll: bool = all {
    reader.phase != Ended,
    chainUntouched,
    reader' = { ...reader, phase: AskedFinalized },
    told' = 0,
    compared' = chain,
    label("poll", None),
  }

  action answerFinalized: bool = all {
    reader.phase == AskedFinalized,
    chainUntouched,
    reader' = { ...reader, phase: compare(reader, reader.held.length()) },
    told' = finalized,
    compared' = chain,
    label("answerFinalized", None),
  }

  action answerHash(number: int): bool = all {
    reader.phase == AskedHash(number),
    chainUntouched,
    reader' = afterHash(reader, chain, number),
    told' = told,
    compared' = chain,
    label("answerHash", Some(number)),
  }

  action answerBlock(number: int): bool = all {
    reader.phase == AskedBlock(number),
    chainUntouched,
    reader' = afterBlock(reader, chain, told, number),
    told' = told,
    compared' = if (chain.length() >= number) chain else compared,
    label("answerBlock", Some(number)),
  }

  action stepChain: bool = {
    nondet l = LABELS.oneOf()
    nondet number = 1.to(HEIGHT).oneOf()
    any { mine(l), truncate(number), finalize(number) }
  }

  /// At most one of these is enabled, for one number.
  action stepAnswer: bool = {
    nondet number = 1.to(HEIGHT + 1).oneOf()
    any { answerFinalized, answerHash(number), answerBlock(number) }
  }

  action step: bool = any { stepChain, poll, stepAnswer }

  def atBoundary: bool = reader.phase == Appended or reader.phase == Retracted

  /// What is held at a boundary is the content of the chain up to there.
  invariant contentIsCanonical =
    atBoundary implies reader.held.indices().forall(i =>
      reader.held[i].length() == i + 1 and isCanonical(compared, reader.held[i]))

  /// A read ends only if a final block was replaced.
  invariant readGoesOn = reader.phase != Ended

  /// No block is forgotten that the chain can still replace.
  invariant forgottenIsFinal =
    reader.settled <= finalized and
      0.to(reader.settled - 1).forall(i => isCanonical(chain, reader.held[i]))

  observation mineSeen = taken.tag == "mine"
  observation truncateSeen = taken.tag == "truncate"
  observation finalizeSeen = taken.tag == "finalize"
  observation pollSeen = taken.tag == "poll"
  observation answerFinalizedSeen = taken.tag == "answerFinalized"
  observation answerHashSeen = taken.tag == "answerHash"
  observation answerBlockSeen = taken.tag == "answerBlock"
  observation appendedSeen = reader.phase == Appended
  observation retractedSeen = reader.phase == Retracted
  observation waitingSeen = reader.phase == Waiting
}
