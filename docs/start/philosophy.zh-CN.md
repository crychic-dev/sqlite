---
summary: '这个驱动为什么在一台服务器上跑 SQLite，配一份永远不坏的备份：什么无论如何都要守住（数据一致，或者最后能变一致），拿什么去换（自动故障转移、跨机器不停机），守住这条承诺的规则，以及它在 CAP、BASE、最终一致性、补偿、RPO 和 RTO 这些概念里站在哪'
description: '判断一台带备份的 SQLite 服务器够不够你的程序用，以及它换掉了什么（故障切换）、守住了什么（一致的数据）。'
audience: app
order: 3
translatedFrom: 76117e7ccc8a
read_when:
  - 决定一台服务器加 SQLite 够不够，还是需要分布式数据库
  - 被问到驱动或复制为什么不自己做故障转移
  - 设计会写、拷贝或备份数据的功能，要决定哪些东西可以拿去换
  - 被问到驱动和 CAP、BASE、最终一致性或高可用是什么关系
---

# 理念：数据保持一致，其他都可以取舍 {#philosophy-data-that-stays-consistent-and-everything-else-is-a-trade-off}

做这个驱动，是为了让你把程序的数据库放在一台服务器上的一个 SQLite 文件里，然后不用再为它操心。这一页讲它靠什么做到，放弃了什么，驱动和它的各个包按什么来评判，以及这些和业界早已有名字的概念怎么对上。

## 唯一不拿去换的东西 {#the-one-thing-that-is-not-traded}

数据必须是一致的，或者最后一定能变成一致的。其他一切都是取舍，每一项取舍都看代价大小。

"最后"允许人来插手。出了问题，只要人按文档操作总能把数据带回正确的状态，问题就算解决了。永远不能接受的，是错了就回不去的数据：报告保存成功却丢了的提交，混进两段历史的备份，恢复出数据库从来没有过的状态。

用分布式系统的话说，这是把安全性（坏事永远不发生）放在活性（好事最后总会发生，这里指有应答）前面。机器丢了，驱动放弃的是应答，直到人把备份恢复出来。它从不放弃的是数据正确。

## 为什么是一台机器 {#why-one-machine}

机器之间的网络随时可能断，断开的那台机器分不清别的机器是挂了还是只是慢。CAP 定理说的是：网络断开期间，分布在多台机器上的系统没法既应答每个请求，又让每个副本都一样。CAP 是成立的，而断网没法排除，所以对这样的系统来说，真正的选择是断网期间怎么做，以及断网之后怎么把事情理顺。

很多系统选择继续应答，事后再让副本对齐（最终一致性，也就是 BASE 背后的思路）。自己做故障转移的系统，比如建立在 Raft 或 Paxos 上的那些，选的是让副本保持一样，代价是好几台对每次写都要达成一致的机器，加上必须在每种时序下都正确的协议。两种都是取舍，哪种都不是白来的。

一台机器写的一个 SQLite 文件，内部没有网络。它的事务是完全一致的，没有断网需要取舍。这个驱动守的就是这一部分。外面的世界放在边上处理，承诺允许多少机制就只用多少：

- **数据库：** 一个进程写它，每次写在调用返回之前就已经提交（[principles.zh-CN.md](principles.zh-CN.md)）。
- **备份：** S3 协议存储里的一份副本，永远不能坏，可以稍微落后一点（[replication.zh-CN.md](../backup/replication.zh-CN.md#what-it-is-for-and-what-it-is-not)）。
- **换到另一台机器：** 由人按文档里的步骤来做。只要备份是对的，人总能把它恢复出来接着跑。

## 拿去换掉的东西 {#what-is-traded-away}

- **自己做故障转移。** 机器丢了，由人在另一台机器上启动程序，程序从备份恢复。自动故障转移要求设计在每种时序下都对，而那里一出错，弄坏的正是备份。
- **跨机器不停机。** 一个在任何一台机器挂掉时都要继续应答的数据库，需要好几台对每次写都达成一致的机器。
- **多台机器写同一个数据库。** 一个文件只有一个写者。
- **机器丢失前的最后一刻。** 还没进备份的写会随机器一起丢，除非程序先等备份完成（`replica.SyncCommit()`）。

备份方案用两个数来说这些代价。恢复点目标（RPO）是一次故障最多丢多少最近的数据：这里大约是最后一秒的写（[实测](../backup/replication.zh-CN.md#when-the-machine-is-lost)），`replica.SyncCommit()` 下返回了的写一条不丢。恢复时间目标（RTO）是程序最多停多久：这里是人启动一台新机器所花的时间，加上恢复本身，大约每 GB 一秒。

如果程序接受不了这些，它需要的是分布式数据库（常被叫作 NewSQL），不是这个驱动。这是合理的选择，只是代价很高：好几台机器，一套共识协议，以及它自己的各种故障。

## 守住承诺的规则 {#the-rules-that-keep-the-promise}

- **一致第一，然后是稳定，然后是速度，最后是内存。** 更快或更省、但可能丢一次写、返回错误结果或削弱提交的改动，不要（[principles.zh-CN.md](principles.zh-CN.md#the-order)）。
- **保证数据一致的东西，必须由不会被时序骗到的机制来执行：** 数据库靠 SQLite 自己的锁，备份靠存储拒绝那些接不上唯一一段历史的写入。时钟、超时、猜别的机器是否还活着，可以让事情更快或更顺手，但永远不能拿来保证安全。对备份来说，这样的写就是写副本的头对象，它是唯一会被改写的对象：每一版只能基于写者读到的那一版写进去，所以第二台机器，或者被暂停、醒来时已经被别人接手的机器，写会被拒绝并停下（[一个副本只有一个写者](../backup/replication.zh-CN.md#one-writer-per-replica)）。
- **驱动判断不了什么是对的时候，就停下并说出来。** 被存储拒绝的复制器会停止上传，返回错误并报告。它从不猜一个答案然后接着干。
- **要人做的事都写下来，并且有检查。** 把数据库换到另一台机器，是文档里的一个步骤，不是藏起来的自动化（[replication.zh-CN.md](../backup/replication.zh-CN.md#moving-to-another-machine)）。人可能做错的步骤，驱动会检查：`replica.Start` 只往什么都没有的数据库里恢复，也从不把数据库和不是它来源的副本混在一起：证明不了是从副本接着往下走的库，作为一份整库接在副本之后，而接手副本只能由人在程序停着时跑一条命令：带 `replica.TakeOver()` 的 `replica.Restore`，它从不覆盖数据库。以后有新的需要人做的事，也照这样写下来并加上检查。
- **每条承诺旁边都写着它的限制。** 驱动保证不了的事列在 [principles.zh-CN.md](principles.zh-CN.md#what-it-cannot-promise)，每个包也各自列出自己的。

## 它在业界这些概念里站在哪 {#where-this-stands-on-the-known-ideas}

### 断网时怎么选 {#choosing-during-a-cut}

- **CAP。** Brewer 提出的猜想，Gilbert 和 Lynch 给出了证明：断网期间，没有系统能既应答每个请求，又让每个副本都一样。Brewer 十二年后回顾时自己说，"三选二"的读法会误导人：只有断网时才需要选，而同样要紧的是断网之后的修复，靠补偿，软件做不到的就交给人（[Brewer 2012](https://www.infoq.com/articles/cap-twelve-years-later-how-the-rules-have-changed/)）。这个驱动让断网进不了数据库，修复交给人，人手里有一份正确的备份。
- **安全性和活性。** Gilbert 和 Lynch 把一致性看作安全性，把可用性看作活性，CAP 只是一条更普遍的规律的一个例子：不可靠的系统没法两样都保证（[Perspectives on the CAP Theorem](https://groups.csail.mit.edu/tds/papers/Gilbert/Brewer2.pdf)）。驱动保证的是安全性。
- **机器之间达成一致（FLP）。** Fischer、Lynch 和 Paterson 证明了：只靠收发消息、又不限定谁能慢到什么程度的一组机器，没法保证一定能达成一致，因为谁都分不清一台机器是死了还是只是慢（[1985](https://groups.csail.mit.edu/tds/papers/Lynch/jacm85.pdf)）。Raft 和 Paxos 不靠时间来保证安全，超时只用来推进（[Kleppmann](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)）。自动故障转移需要的就是这一整套机制，驱动不做它。
- **故障转移很难做对。** Jepsen 的测试发现过一些故障转移设计会丢掉已经确认过的写：MongoDB 旧的复制协议会丢掉多数机器已经确认的写（[2017](https://jepsen.io/analyses/mongodb-3-4-0-rc3)），Redis-Raft 的开发版本每次故障转移都会丢掉全部已提交的数据（[2020](https://jepsen.io/analyses/redis-raft-1b3fbf6)）。两者本来都是为了安全地做故障转移而做的。

### 备份拿什么去换 {#what-the-backup-trades}

- **BASE 和最终一致性。** BASE（基本可用、软状态、最终一致）是 Pritchett 起的名字，指那些允许数据暂时对不上、以此保持在线的设计（[2008](https://queue.acm.org/detail.cfm?id=1394128)）。Vogels 给最终一致性下的定义是：只要不再有新的写，每次读最后都会返回最后那次写的值（[2008](https://www.allthingsdistributed.com/2008/12/eventually_consistent.html)）。这里的数据库从来不处在那种状态：每次提交都是完全一致的。只有备份是最终一致的：它比数据库落后大约一秒，写一停下来就追上。
- **延迟还是一致（PACELC）。** Abadi 补充说，就算完全不断网，保存副本的系统也还是要在等不等对方确认之间取舍（[2012](https://www.cs.umd.edu/~abadi/papers/abadi-pacelc.pdf)）。备份让程序自己做这个取舍：默认提交不等上传，开了 `replica.SyncCommit()` 每次提交都等它（[等到写入进了存储](../backup/replication.zh-CN.md#waiting-until-a-write-is-in-the-store)）。
- **记忆、猜测和道歉。** Helland 和 Campbell 说得很直白：提交之后才送出去的副本是一个很靠谱的猜测，不是板上钉钉，所以系统要么等副本、付出延迟，要么省下延迟、准备好道歉，有些道歉要交给人来做（[Building on Quicksand](https://arxiv.org/abs/0909.1788)）。机器丢失前的最后一秒就是这样的道歉，写值不值得等，由程序自己决定。

### 事后怎么理顺 {#putting-things-right-after}

- **补偿。** saga 撤销一个已经提交的步骤，靠的是再做一个抵消它的新步骤，而不是回到过去（[Garcia-Molina 和 Salem 1987](https://www.cs.cornell.edu/andru/cs711/2002fa/reading/sagas.pdf)）。Brewer 举的例子是银行：断网时 ATM 照样能用，银行保证正确靠的不是一致性，而是对账和补偿。这里的数据库只往前走：要改正一个错误，就读备份里之前某个时候的数据，把改正作为新的写写回去（[看之前某个时候的数据](../backup/replication.zh-CN.md#looking-at-an-earlier-state)）。
- **日志才是真相。** Helland 说：会计不用橡皮擦，账本只追加不修改，数据库只是它日志的一份缓存（[Immutability Changes Everything](https://www.cidrdb.org/cidr2015/Papers/CIDR15_Paper16.pdf)）。备份就是这样一份日志：每个文件只写一次，之后不再改，所以恢复出来的只能是数据库真有过的状态。
- **在两端检查。** Saltzer、Reed 和 Clark 说：一次传输对不对，只有传输的两端能确认，中间的网络再可靠也只是少重试几次（[1984](https://web.mit.edu/Saltzer/www/publications/endtoend/endtoend.pdf)）。恢复时，每个文件的校验和都由恢复自己来查，不信存储，`replica.Verify` 则检查备份能不能恢复（[确认备份能恢复](../backup/replication.zh-CN.md#checking-that-the-backup-restores)）。
- **推送求快，读表求对。** 道理同上，推给浏览器或另一个系统里副本的改动，只是省了一次读，并不能让副本变对：改动可能来两次，可能来晚，也可能到不了离开过的客户端。副本对，是因为它会回到表里重读：第一次连上时，出现缺口之后，以及放在数据库外面的副本隔一段时间对一次账。什么时候该读，[realtime](../queue-and-changes/realtime.zh-CN.md#keep-the-page-the-cache-and-the-index-consistent-with-the-table) 和 [cdc](../queue-and-changes/cdc.zh-CN.md#what-it-guarantees) 两篇文档里写了。

### 出了问题的时候 {#when-something-is-wrong}

- **快速失败。** Gray 说：一个部件要么做对，要么停下（[Why Do Computers Stop，1985](https://lasr.cs.ucla.edu/classes/239_1.fall00/papers/gray85.txt)）。被存储拒绝的复制器会停下并说出来。Gray 还发现，在他研究的那些宕机里，有 42% 是运维系统的人造成的，所以人要走的步骤不只是写下来，还要有检查。
- **防护令牌（fencing）。** Kleppmann 指出，靠时间过期的锁没法让一次写变得安全：一个被暂停的进程醒来后，可能还以为锁在自己手里，所以必须由存储自己拒绝旧持有者的写（[How to do distributed locking](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)）。复制器不靠租约：存储只接受基于写者读到的那一版去写头对象，别的一律拒绝，这就是这种拒绝。

### 为什么一台机器常常就够了 {#why-one-machine-is-often-enough}

- **SQLite 自己的建议。** SQLite 适合大多数中低流量的网站。当很多写者必须在同一刻写、"没法排队轮流来"，或者网站需要好几台服务器时，客户端/服务器数据库更合适（[Appropriate Uses For SQLite](https://www.sqlite.org/whentouse.html)）。这个驱动就是那个队：程序里的写者在 Go 里轮流来，并且共用提交。
- **一台机器能走得比看上去远。** McSherry、Isard 和 Murray 发现，有些系统要用很多台机器才能比过一个写得好的单线程程序（[Scalability! But at what COST?](https://www.usenix.org/system/files/conference/hotos15/hotos15-paper-mcsherry.pdf)）。拆分之前，先换一台更快的机器（[scaling.zh-CN.md](../guides/scaling.zh-CN.md#1-scale-up-first)）。
- **消息和数据在同一个事务里。** Pritchett 把消息队列放在和数据同一个数据库里，这样两者在一个事务里提交，系统之间不需要两阶段提交。Helland 补充说，这样的消息至少到一次，所以处理它的代码要能安全地重复执行（[Life beyond Distributed Transactions](https://www.cidrdb.org/cidr2007/papers/cidr07p15.pdf)）。[queue](../queue-and-changes/queue.zh-CN.md#publish-with-your-own-write) 和 [cdc](../queue-and-changes/cdc.zh-CN.md#what-it-guarantees) 两个包就是这样做的：消息或改动和写一起提交，至少到一次。
