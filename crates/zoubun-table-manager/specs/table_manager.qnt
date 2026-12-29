/// How the claimants of names in one `zoubun-table-manager` registry agree on one group for each
/// name, when replies are lost, publishes land late, claimants race for a number and are replaced in
/// the middle of a claim.
///
/// **Covers** what depends on the order of those events: the registry on one object store, the
/// publishes in flight, and the claimants with what each waits for.
///
/// **Leaves out** table formats, which one call compares on its own, and the creation of the table
/// after the claim. Also encoding, requests that read and fail, and how often a request is repeated,
/// so an instance has fewer faults than a claimant has retries.
///
/// Of the invariants of the registry it states the three that break without the store's promises:
/// R-1, R-2 and R-4. The model check in `src/tests/check_claim.rs` holds these and R-3, that the
/// numbers have no gap, on the shipped code.
///
/// **Belongs to** `protocol::Claimant` and `Registry` in `crates/zoubun-table-manager`, and changes
/// in the same pull request as they do. `tests/quint-table-manager.rs` replays its traces on them.
///
/// A claimant makes one group, and both have one number. The content of an entry is that number: the
/// entry registers the group with the name that its claimant wants.
module table_manager {
  import object_store.* from "../../zoubun-file-store/specs/object_store"
  export object_store.*

  /// Places for a claimant. A claimant that takes a place ends the one that was there.
  const CLAIMANTS: Set[int]
  const NAMES: Set[int]
  /// Bounds that make an instance finite: the claimants over time, failed requests.
  const MAX_CLAIMS: int
  const MAX_FAULTS: int

  /// What a claimant waits for. The number is that of the entry it wants to write.
  type Phase =
    | Absent
    | ReadingLog
    | Publishing(int)
    | ReadingBack(int)
    // The name is registered with this group.
    | Holding(int)

  /// `id` is the number of the claimant and of the group it made.
  type Claimant = { id: int, phase: Phase }

  type Table = { name: int, group: int }

  /// Why a request did not succeed: an entry has the number, or the request failed. One that failed
  /// was not applied, was applied, or may still be.
  type Fault = Taken | Unsent | LostReply | Late

  type Picks = {
    claimant: Option[int],
    name: Option[int],
    entry: Option[int],
    content: Option[int],
    fault: Option[Fault],
  }

  var claimants: int -> Claimant
  /// The name that each claimant wants, in the order in which they began.
  var wanted: List[int]
  /// How many requests failed.
  var faults: int
  /// What claimants were told.
  var told: Set[Table]
  /// The name and the arguments of the last action, for the replay: `quint test` records none.
  var taken: { tag: str, value: Picks }

  pure val NO_PICKS: Picks =
    { claimant: None, name: None, entry: None, content: None, fault: None }

  pure def by(c: int): Picks = { ...NO_PICKS, claimant: Some(c) }

  pure def entryKey(seq: int): Key =
    { group: 0, segment: Meta, name: Numbered(seq), extension: "entry" }

  pure def numberOf(key: Key): int =
    match key.name {
      | Numbered(n) => n
      | Identified(n) => n
    }

  pure def highest(seqs: Set[int]): int = seqs.fold(0, (h, n) => if (n > h) n else h)

  pure def tableOf(names: List[int], content: int): Table =
    { name: names[content - 1], group: content }

  /// The tables of the entries 1 to `head`, in their order.
  pure def tablesUpTo(store: Key -> Object, names: List[int], last: int): List[Table] =
    range(1, last + 1).foldl([], (l, n) => l.append(tableOf(names, store.get(entryKey(n)).content)))

  /// The groups that a list of tables gives a name.
  pure def groupsOf(tables: List[Table], name: int): Set[int] =
    tables.indices().filter(i => tables[i].name == name).map(i => tables[i].group)

  action label(tag: str, value: Picks): bool = taken' = { tag: tag, value: value }

  action init: bool = all {
    storeInit,
    claimants' = CLAIMANTS.mapBy(_ => { id: 0, phase: Absent }),
    wanted' = [],
    faults' = 0,
    told' = Set(),
    taken' = { tag: "init", value: NO_PICKS },
  }

  /// Nothing changes but the store, the phase of the claimant at `c` and its faults.
  action goesOn(c: int, phase: Phase): bool = all {
    claimants' = claimants.set(c, { ...claimants.get(c), phase: phase }),
    wanted' = wanted,
    told' = match phase {
      | Holding(g) => told.union(Set({ name: wanted[claimants.get(c).id - 1], group: g }))
      | _ => told
    },
  }

  action noFault: bool = faults' = faults

  action oneFault: bool = all { faults < MAX_FAULTS, faults' = faults + 1 }

  /// The claimant at `c`, if any, is lost. Another one makes a group and wants `name`.
  action claim(c: int, name: int): bool = all {
    wanted.length() < MAX_CLAIMS,
    untouched,
    claimants' = claimants.set(c, { id: wanted.length() + 1, phase: ReadingLog }),
    wanted' = wanted.append(name),
    told' = told,
    noFault,
    label("claim", { ...by(c), name: Some(name) }),
  }

  action readLog(c: int): bool = {
    nondet found = listings(0, Meta, FromStart).oneOf()
    readLogAs(c, found)
  }

  /// The claimant takes the group that its name has, or wants the number after the head. A listing
  /// that misses entries only lowers the head: each one below it is read.
  action readLogAs(c: int, found: Set[Key]): bool = {
    val last = highest(found.map(k => k.numberOf()))
    val groups = tablesUpTo(objects, wanted, last).groupsOf(wanted[claimants.get(c).id - 1])
    all {
      claimants.get(c).phase == ReadingLog,
      listComplete(0, Meta, FromStart, found),
      goesOn(c, if (groups == Set()) Publishing(last + 1) else Holding(highest(groups))),
      noFault,
      label("readLog", by(c)),
    }
  }

  // The entry whose publish or read the claimant waits for. Empty if it waits for another thing.

  pure def publishes(claimant: Claimant): Set[int] = match claimant.phase {
    | Publishing(n) => Set(n)
    | _ => Set()
  }

  pure def readsBack(claimant: Claimant): Set[int] = match claimant.phase {
    | ReadingBack(n) => Set(n)
    | _ => Set()
  }

  action published(c: int): bool = {
    nondet seq = claimants.get(c).publishes().oneOf()
    val id = claimants.get(c).id
    all {
      putApplied(entryKey(seq), id),
      goesOn(c, Holding(id)),
      noFault,
      label("published", by(c)),
    }
  }

  /// The entry was there before, or may have been written, or may still be. A request that finds an
  /// entry is answered, so nothing else can happen to it.
  action publishUnclear(c: int, fault: Fault): bool = {
    nondet seq = claimants.get(c).publishes().oneOf()
    val id = claimants.get(c).id
    val key = entryKey(seq)
    all {
      has(key) == (fault == Taken),
      match fault {
        | Taken => putExists(key)
        | Unsent => putFailed
        | LostReply => putLostReply(key, id)
        | Late => putLate(key, id)
      },
      goesOn(c, ReadingBack(seq)),
      if (fault == Taken) noFault else oneFault,
      label("publishUnclear", { ...by(c), fault: Some(fault) }),
    }
  }

  /// The claimant finds its own entry, that of another, or none. It publishes again only then.
  action readBack(c: int): bool = {
    nondet seq = claimants.get(c).readsBack().oneOf()
    val id = claimants.get(c).id
    val key = entryKey(seq)
    all {
      any {
        all {
          getFound(key, Always),
          goesOn(c, if (objects.get(key).content == id) Holding(id) else ReadingLog),
        },
        all { getNotFound(key, Always), goesOn(c, Publishing(seq)) },
      },
      noFault,
      label("readBack", by(c)),
    }
  }

  // What happens without a claimant.

  action nobodyActs: bool = all {
    claimants' = claimants,
    wanted' = wanted,
    told' = told,
    noFault,
  }

  action landEntry(seq: int, content: int): bool = all {
    landPut(entryKey(seq), content),
    nobodyActs,
    label("landEntry", { ...NO_PICKS, entry: Some(seq), content: Some(content) }),
  }

  action landEntryRefused(seq: int, content: int): bool = all {
    landPutRefused(entryKey(seq), content),
    nobodyActs,
    label("landEntryRefused", { ...NO_PICKS, entry: Some(seq), content: Some(content) }),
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

  action stepClaim: bool = {
    nondet c = CLAIMANTS.oneOf()
    nondet name = NAMES.oneOf()
    claim(c, name)
  }

  action stepRequest: bool = {
    nondet c = CLAIMANTS.oneOf()
    nondet fault = Set(Taken, Unsent, LostReply, Late).oneOf()
    any { readLog(c), published(c), publishUnclear(c, fault), readBack(c) }
  }

  action step: bool = any { stepClaim, stepRequest, stepLate }

  /// The same steps, for sampling: the simulator picks a branch at random, and with `step` most
  /// claimants are replaced before they have published anything.
  action weightedStep: bool = any { step, stepRequest, stepRequest, stepRequest }

  def tables: List[Table] = tablesUpTo(objects, wanted, objects.keys().size())

  /// R-1. No name is registered twice.
  invariant namesAreUnique =
    tables.indices().map(i => tables[i].name).size() == tables.length()

  /// R-2. No group is registered twice.
  invariant groupsAreUnique =
    tables.indices().map(i => tables[i].group).size() == tables.length()

  /// R-4. What a claimant was told is what the registry says.
  invariant toldIsRegistered =
    told.forall(t => tables.indices().exists(i => tables[i] == t))

  // One observation for each action, and for what some of them can lead to.

  observation claimSeen = taken.tag == "claim"
  observation readLogSeen = taken.tag == "readLog"
  observation publishedSeen = taken.tag == "published"
  observation publishUnclearSeen = taken.tag == "publishUnclear"
  observation numberTakenSeen = taken.value.fault == Some(Taken)
  observation readBackSeen = taken.tag == "readBack"
  observation landEntrySeen = taken.tag == "landEntry"
  observation landEntryRefusedSeen = taken.tag == "landEntryRefused"
  /// A claimant lost its number to an entry of another.
  observation beganAgainSeen = taken.tag == "readBack"
    and CLAIMANTS.exists(c =>
      taken.value.claimant == Some(c) and claimants.get(c).phase == ReadingLog)
  /// A claimant was told a group that another one made.
  observation groupOfAnotherSeen = CLAIMANTS.exists(c => match claimants.get(c).phase {
    | Holding(g) => g != claimants.get(c).id
    | _ => false
  })
}

/// Small enough to visit every state: two claimants at once and three over time, one failed request.
module table_manager_small {
  import table_manager(
    CLAIMANTS = Set(1, 2), NAMES = Set(1, 2), MAX_CLAIMS = 3, MAX_FAULTS = 1,
    ATOMIC_CREATE = true, CONSISTENT_READ = true, CONSISTENT_LIST = true,
    DISTINCT_VERSIONS = true
  ).*
}
