---
summary: Why this driver runs SQLite on one server with a backup that never breaks, what it keeps at any cost (data that is consistent, or can be made consistent), what it trades away (failover, staying up across machines), the rules that keep that promise, and where it stands on CAP, BASE, eventual consistency, compensation, RPO and RTO
description: 'Decide whether one server with SQLite and a backup is enough for your program, and what you give up (failover) and what you keep (consistent data).'
audience: app
order: 3
read_when:
  - Deciding whether one server with SQLite is enough for a program, or whether it needs a distributed database
  - Asked why the driver or the replicator does not fail over by itself
  - Designing a feature that writes, copies or backs up data, and deciding what may be traded
  - Asked how the driver relates to CAP, BASE, eventual consistency or high availability
---

# Philosophy: data that stays consistent, and everything else is a trade-off

This driver exists so that you can run a program's database as one SQLite file on one server, and stop worrying about it. This page says what that rests on, what it gives up, how every part of the driver and its packages is judged, and how this fits the ideas the field already has names for.

## The one thing that is not traded

The data must be consistent, or it must be possible to make it consistent in the end. Every other property is a trade, and each trade is judged by what it costs.

"In the end" allows a person to step in. If something goes wrong and a person, following the docs, can always bring the data back to a correct state, the problem is solved. What is never acceptable is data that is wrong with no way back: a lost commit that was reported as saved, a backup that mixes two histories, a restore that gives a state the database never had.

In the words of distributed systems, this is safety (nothing bad ever happens) kept over liveness (something good happens in the end, here: an answer). When a machine is lost, the driver gives up answering until a person restores. It never gives up the data being right.

## Why one machine

A network between machines can always be cut, and a machine cut off cannot tell whether the others are down or only slow. The CAP theorem says that while it is cut, a system spread over machines cannot both answer every request and keep every copy the same. CAP is true, and cuts cannot be ruled out, so for such a system the real choice is what it does during a cut, and how it puts things right after one.

Many systems choose to keep answering and make the copies agree later (eventual consistency, the idea behind BASE). Systems that fail over by themselves, such as those built on Raft or Paxos, keep the copies the same instead, and pay with several machines that must agree on every write and protocols that must be right in every timing. Both are trades. Neither is free.

One SQLite file written by one machine has no network inside it. Its transactions are fully consistent, with no cut to choose around. That is the part this driver keeps. The rest of the world is handled at the edge, with as little machinery as the promise allows:

- **The database:** one process writes it, and every write is committed before the call returns ([principles.md](principles.md)).
- **The backup:** a copy in S3-compatible storage that must never break, and may be a little behind ([replication.md](../backup/replication.md#what-it-is-for-and-what-it-is-not)).
- **Moving to another machine:** done by a person, in steps the docs give. While the backup is right, a person can always restore it and carry on.

## What is traded away

- **Failing over by itself.** When the machine is lost, a person starts the program on another one and it restores the backup. Automatic failover needs a design that is right in every timing, and a mistake there is exactly what breaks a backup.
- **Staying up across machines.** A database that must answer while any one machine is down needs several machines that agree on every write.
- **Writes from several machines to one database.** One file has one writer.
- **The last moment before a lost machine.** Writes not yet in the backup are lost with the machine, unless the program waits for the backup first (`replica.SyncCommit()`).

Backup plans name these costs with two numbers. The recovery point objective (RPO) is how much recent data a failure may cost: here about the last second of writes ([measured](../backup/replication.md#when-the-machine-is-lost)), and nothing for a write that returned under `replica.SyncCommit()`. The recovery time objective (RTO) is how long the program may be down: here as long as a person takes to start a new machine, plus the restore, which takes about a second per GB.

If a program cannot accept these, it needs a distributed database (often called NewSQL), not this driver. That is a fair choice, and a costly one: several machines, a consensus protocol, and its failure modes.

## The rules that keep the promise

- **Consistency first, then stability, then speed, then memory.** A change that is faster or smaller but could lose a write, return a wrong result or weaken a commit is not taken ([principles.md](principles.md#the-order)).
- **What keeps data consistent is enforced by something that cannot be fooled by timing:** SQLite's own lock for the database, and for the backup a write the store refuses when it would not continue the one history. Clocks, timeouts and guesses about whether another machine is alive may make things faster or friendlier, never safe. For the backup, that write is the write of the head of the replica, the one object ever written over: each version is written only over the version the writer read, so a second machine, or one that paused and woke up after another took over, has its write refused and stops ([one writer per replica](../backup/replication.md#one-writer-per-replica)).
- **When the driver cannot tell what is right, it stops and says so.** A replicator refused by the store stops uploading, returns an error and reports it. It never guesses and carries on.
- **What a person must do is written down, and checked.** Moving a database to another machine is a step in the docs, not hidden automation ([replication.md](../backup/replication.md#moving-to-another-machine)). Where a person can get a step wrong, the driver checks it: `replica.Start` restores only into a database that holds nothing, and never mixes a database with a replica it did not come from: a database it cannot prove goes on from the replica goes after it as a full copy, and a replica is taken over only by a command a person runs with the program stopped, `replica.Restore` with `replica.TakeOver()`, which never writes over a database. Anything new a person must do is written down and checked the same way.
- **Every promise has its limits written next to it.** What the driver cannot promise is listed in [principles.md](principles.md#what-it-cannot-promise), and each package lists its own.

## Where this stands on the known ideas

### Choosing during a cut

- **CAP.** Brewer's conjecture, proven by Gilbert and Lynch: during a cut, no system answers every request and keeps every copy the same. Brewer's own look back twelve years later says the "two of three" reading misleads: the choice only comes up during a cut, and what matters as much is the repair after it, by compensation and, when software cannot, by a person ([Brewer 2012](https://www.infoq.com/articles/cap-twelve-years-later-how-the-rules-have-changed/)). This driver keeps the cut out of the database and leaves the repair to a person with a backup that is right.
- **Safety and liveness.** Gilbert and Lynch describe consistency as safety and availability as liveness, and CAP as one case of a general rule: an unreliable system cannot promise both ([Perspectives on the CAP Theorem](https://groups.csail.mit.edu/tds/papers/Gilbert/Brewer2.pdf)). The driver promises safety.
- **Agreement between machines (FLP).** Fischer, Lynch and Paterson proved that machines that only exchange messages, with no limit on how slow one may be, cannot be sure to agree, because none can tell a dead machine from a slow one ([1985](https://groups.csail.mit.edu/tds/papers/Lynch/jacm85.pdf)). Raft and Paxos stay safe without counting on time and use timeouts only to make progress ([Kleppmann](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)). That is the machinery automatic failover needs, and the driver does not build it.
- **Failover is hard to get right.** Jepsen's tests have found failover designs that lost writes they had confirmed: MongoDB's older replication protocol could lose writes a majority of its machines had acknowledged ([2017](https://jepsen.io/analyses/mongodb-3-4-0-rc3)), and development builds of Redis-Raft lost all committed data on any failover ([2020](https://jepsen.io/analyses/redis-raft-1b3fbf6)). Both were built to fail over safely.

### What the backup trades

- **BASE and eventual consistency.** BASE (basically available, soft state, eventually consistent) is Pritchett's name for designs that stay up by letting data be out of step for a while ([2008](https://queue.acm.org/detail.cfm?id=1394128)). Vogels defines eventual consistency: if no new writes come, every read in the end returns the last one ([2008](https://www.allthingsdistributed.com/2008/12/eventually_consistent.html)). The database here is never in that state: each commit is fully consistent. Only the backup is eventually consistent: it trails the database by about a second and catches up when writes pause.
- **Latency or consistency (PACELC).** Abadi adds that with no cut at all, a system that keeps copies still trades waiting for agreement ([2012](https://www.cs.umd.edu/~abadi/papers/abadi-pacelc.pdf)). The backup lets the program make that trade: by default a commit does not wait for the upload, and with `replica.SyncCommit()` each commit waits for it ([waiting until a write is in the store](../backup/replication.md#waiting-until-a-write-is-in-the-store)).
- **Memories, guesses and apologies.** Helland and Campbell put it plainly: a copy shipped after the commit is a good guess, not a sure bet, so a system either waits for the copy and pays in latency, or saves the latency and is ready to apologize, and some apologies go to a person ([Building on Quicksand](https://arxiv.org/abs/0909.1788)). The last second before a lost machine is that apology, and the program decides whether its writes are worth waiting for instead.

### Putting things right after

- **Compensation.** A saga undoes a step that already committed with a new step that cancels it, not by going back in time ([Garcia-Molina and Salem 1987](https://www.cs.cornell.edu/andru/cs711/2002fa/reading/sagas.pdf)). Brewer's example is the bank whose ATMs keep working while cut off, and which stays correct not by consistency but by auditing and compensation. Here the database only moves forward: to fix a mistake, read an earlier state of the backup and write the corrections back as new writes ([an earlier state](../backup/replication.md#looking-at-an-earlier-state)).
- **The log is the truth.** Helland: accountants don't use erasers, a ledger is only appended to, and a database is a cache of its log ([Immutability Changes Everything](https://www.cidrdb.org/cidr2015/Papers/CIDR15_Paper16.pdf)). The backup is such a log: each file is written once and never changed, which is why a restore can only give states the database really had.
- **Checked at the ends.** Saltzer, Reed and Clark: only the two ends of a transfer can make sure it is correct, and a careful network in between only saves retries ([1984](https://web.mit.edu/Saltzer/www/publications/endtoend/endtoend.pdf)). A restore checks the checksum of every file itself instead of trusting the store, and `replica.Verify` checks that the backup restores ([checking](../backup/replication.md#checking-that-the-backup-restores)).
- **Push for speed, read for correctness.** For the same reason, a change pushed to a browser or to a copy in another system only saves a read: it does not make the copy right, since a change can come twice, late, or not reach a client that was away. A copy is right because it is read again from the table: at the first connection, after a gap, and now and then for a copy outside the database. The [realtime](../queue-and-changes/realtime.md#keep-the-page-the-cache-and-the-index-consistent-with-the-table) and [cdc](../queue-and-changes/cdc.md#what-it-guarantees) docs say when.

### When something is wrong

- **Fail fast.** Gray: a part should either do the right thing or stop ([Why Do Computers Stop, 1985](https://lasr.cs.ucla.edu/classes/239_1.fall00/papers/gray85.txt)). A replicator the store refuses stops and says so. Gray also found that people running the systems caused 42% of the outages he studied, which is why the steps a person takes are checked, not only written down.
- **Fencing.** Kleppmann shows that a lock that expires with time cannot make a write safe: a paused process can wake up sure it still holds it, so the storage itself must refuse writes from an old holder ([How to do distributed locking](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)). The replicator holds no lease: the store refuses a write of the head over any version but the one the writer read, which is that refusal.

### Why one machine is often enough

- **SQLite's own advice.** SQLite works for most low to medium traffic websites, and a client/server database fits better when many writers must write at the same instant and "cannot queue up and take turns", or when the site needs several servers ([Appropriate Uses For SQLite](https://www.sqlite.org/whentouse.html)). This driver is that queue: the writers of a program take turns in Go and share commits.
- **One machine goes further than it looks.** McSherry, Isard and Murray found systems that needed many machines to beat one well written thread ([Scalability! But at what COST?](https://www.usenix.org/system/files/conference/hotos15/hotos15-paper-mcsherry.pdf)). Before splitting, use a faster machine ([scaling.md](../guides/scaling.md#1-scale-up-first)).
- **Messages in the same transaction.** Pritchett keeps a queue of messages in the same database as the data, so both commit in one transaction with no two-phase commit between systems. Helland adds that such messages come at least once, so their handling must be safe to repeat ([Life beyond Distributed Transactions](https://www.cidrdb.org/cidr2007/papers/cidr07p15.pdf)). The [queue](../queue-and-changes/queue.md#publish-with-your-own-write) and [cdc](../queue-and-changes/cdc.md#what-it-guarantees) packages work this way: a message or a change commits with the write, and comes at least once.
