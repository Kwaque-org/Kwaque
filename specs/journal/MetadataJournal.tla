--------------------------- MODULE MetadataJournal ---------------------------
(***************************************************************************)
(* The metadata journal of one shard: a fixed set of files written in      *)
(* place, the crashes that can interrupt any step, and the start that      *)
(* follows. What a start finds is a function of the bytes it reads, so     *)
(* every property of a start is checked on every image a crash can leave.  *)
(*                                                                         *)
(* A file is a row of blocks. Its first write names the file's sequence and *)
(* incarnation, where the file before it ends, and a summary of every      *)
(* group. Writes of accepted batches follow, one record a block. The last  *)
(* record of a write says that it is, and every record says where its      *)
(* write began: everything before that was durable when it was encoded. A  *)
(* file that is left ends in a seal that names its successor.              *)
(*                                                                         *)
(* A file's last three blocks are its footers, written in place, over the  *)
(* oldest of them. A footer says how far the file was durable, which       *)
(* nothing else proves of its last write, and the number of the start that *)
(* wrote it. Every start takes the next number and serves once every       *)
(* footer holds it: then one can be lost to a crash while it is written    *)
(* over and one more damaged, and the third still tells. The number is the *)
(* term of what the start accepts, so no two entries share index and term, *)
(* and no start takes room from the log.                                   *)
(*                                                                         *)
(* A batch's number stands for the chain value of its entries: no number   *)
(* is used twice, and an entry records the number of the one before it, so *)
(* a number fixes the whole history behind it.                             *)
(*                                                                         *)
(* A report and the completion it follows are one step. A crash between    *)
(* them leaves what a crash before the completion can leave.               *)
(*                                                                         *)
(* The platform's guarantees the model rests on:                           *)
(*  - a sector is written whole or not at all, a larger write in any part; *)
(*  - a synchronized write that completed, or a write that a completed     *)
(*    flush covered, is found after a power loss (open(2) O_DSYNC,         *)
(*    fsync(2));                                                           *)
(*  - between two starts that served, at most MaxDamage durable blocks are *)
(*    damaged: they read as garbage or as zeros;                           *)
(*  - a checksum tells a damaged or partly written record.                 *)
(*  - what a dead process was writing has ended before the next start      *)
(*    reads, which the kernel sees to for linux-aio alone.                 *)
(* A block written over in place is not assumed to be whole after a power  *)
(* loss: it may be neither what it was nor what it was to be.              *)
(*                                                                         *)
(* Left out: how a journal is first made; the files of a snapshot, taken   *)
(* as durable when `snap` is set; a group's removal and a snapshot         *)
(* installed from elsewhere; a read that holds a file back from being      *)
(* freed; a set that a start makes larger, smaller or of other sizes; an   *)
(* overwrite's room, which its caller sees to here and nobody in the       *)
(* journal; a payload that looks like a record, which positions and        *)
(* incarnations refuse.                                                    *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, Sequences, TLC

CONSTANTS
    FileCount,      \* files in the set
    Blocks,         \* blocks in a file, its first write's among them
    FirstBlocks,    \* blocks of a file's first write, 1 or 2
    CohortBlocks,   \* the most blocks one write of accepted batches takes
    GroupCount,     \* groups, numbered from 1
    Heavy,          \* groups that are snapshotted; the others are carried
    Filled,         \* files already full of entries at the beginning
    Kinds,          \* what is proposed: "single", "pair", "overwrite", "freeing"
    MaxProposals,   \* perturbations are bounded where they are taken; the
    MaxCrashes,     \* journal's own steps never are
    MaxDamage,
    DeviceFills,    \* how often a snapshot finds the device full, until a freeing
                    \*   command commits: at first, then after each snapshot
    Garbles,        \* a power loss leaves garbage in a block that was not durable
    ForMemory,      \* groups also give up their entries for the memory they take
    CrashKeeps,     \* a crash that loses nothing: a control, not a crash
    Omitted         \* the rules left out; {} is the protocol

Rules == {
    \* the write path
    "answer_after_seal", "seal_after_first", "cohort_trimmed", "certification",
    \* the start's number
    "new_term", "number_durable_first", "number_in_every_footer", "third_footer",
    "oldest_footer_first",
    \* room
    "room_counted", "last_file_kept", "freeing_file_kept",
    \* reclamation
    "free_when_durable", "not_during_a_cut", "carry_checked", "one_at_a_time",
    "zeroed_before_reuse", "name_retired_first", "front_zeroed_last",
    \* a start
    "whole_writes", "whole_first_write", "read_past_damage", "chain", "incarnation",
    "zeros_flushed", "last_write_flushed", "head_flushed_before_seal", "seal_written",
    "previous_flushed", "goes_on_in_head"}
ASSUME Omitted \subseteq Rules
Keeps(rule) == rule \notin Omitted

\* A file holds its first write, its seal, its footers and a record of every
\* group's own: a whole reclaim.
ASSUME FileCount >= 4 /\ FirstBlocks \in 1..2 /\ Blocks >= FirstBlocks + 4 + GroupCount

Files == 1..FileCount
Cells == 0..(Blocks - 1)
Front == 0..(FirstBlocks - 1)
End == Blocks - 3                       \* where the records and the seal end
Log == FirstBlocks..(End - 1)
Footers == End..(End + (IF Keeps("third_footer") THEN 2 ELSE 1))
Groups == 1..GroupCount
Half == FileCount \div 2

VARIABLES
    disk,       \* each block as a power loss leaves it
    page,       \* each block as it is read: other than disk only once a process died
    fly,        \* writes issued and not completed
    all,        \* every batch ever accepted, by its number
    cur,        \* the numbers in force, in the order accepted:
    issued,     \*   how many of them a write was issued for,
    durable,    \*   how many are durable,
    answered,   \*   how many were answered,
    certified,  \*   and how many something written later proves durable
    run,        \* the files in use, oldest first; the last is the head
    seqno,      \* the head's sequence
    use,        \*   and incarnation: the crashes before it was begun
    pos,        \* the head's next block
    cut,        \* the file being left and where it ends, until its seal is durable
    free,       \* files that are zeros
    dirty,      \* files to be zeroed, one at a time, and the first one's next step
    retiring,
    phase,      \* "run", "down", "refused", or a step of a start
    found,      \* what a start finds, once the shard is down
    life,       \* the number of the start that serves
    carry,      \* entries read back for a carry
    snap,       \* the last index of a snapshot whose files are durable
    room,       \* the device has room for a snapshot's files,
    fills,      \*   and is found full this many times more
    crashes,
    damage,     \* damaged since a start last served,
    hurt        \*   and ever

files == <<disk, page, fly>>
log == <<all, cur, issued, durable, answered, certified>>
set == <<run, seqno, use, pos, cut, free, dirty, retiring>>
owners == <<life, carry, snap, room, fills>>
bounds == <<crashes, damage, hurt>>
vars == <<files, log, set, phase, found, owners, bounds>>

Last(s) == s[Len(s)]
Range(s) == {s[i] : i \in DOMAIN s}
Smaller(a, b) == IF a < b THEN a ELSE b
Greatest(S) == CHOOSE x \in S : \A y \in S : y <= x
Least(S) == CHOOSE x \in S : \A y \in S : x <= y

-----------------------------------------------------------------------------
(* Batches. "single" and "overwrite" hold one entry, "pair" one in each of  *)
(* two groups, "freeing" one whose commit makes room on the device. The     *)
(* others are a group's own: "taken" says that a snapshot holds the entries *)
(* up to index `at`, the last of them number `p`; "carry" repeats every     *)
(* entry the group retains, from index `at`.                                *)

NoEntry == [i |-> 0, t |-> 0, p |-> 0]
Entries(kind, S, e) == [k |-> kind, g |-> 0, at |-> 0, p |-> 0, c |-> <<>>,
                        e |-> [g \in Groups |-> IF g \in S THEN e[g] ELSE NoEntry]]
Own(kind, g, at, p, c) == [k |-> kind, g |-> g, at |-> at, p |-> p, c |-> c,
                           e |-> [h \in Groups |-> NoEntry]]
Size(v) == IF all[v].k = "pair" THEN 2 ELSE 1

\* A group: its first retained index, the entry before it, the entries from
\* there on, and its term.
Blank == [first |-> 1, base |-> 0, ids |-> <<>>, term |-> 1]
LastIndex(s) == s.first + Len(s.ids) - 1
Tip(s) == IF s.ids = <<>> THEN s.base ELSE Last(s.ids)

After(s, g, v) ==
    LET o == all[v]
    IN IF o.e[g].i > 0
       THEN [s EXCEPT !.ids = Append(SubSeq(@, 1, o.e[g].i - s.first), v), !.term = o.e[g].t]
       ELSE IF o.g # g THEN s
       ELSE CASE o.k = "taken" -> [s EXCEPT !.first = o.at + 1, !.base = o.p,
                                            !.ids = SubSeq(@, o.at - s.first + 2, Len(@))]
            []   OTHER -> s
RECURSIVE Fold(_, _, _)
Fold(s, g, n) == IF n = 0 THEN s ELSE After(Fold(s, g, n - 1), g, cur[n])
\* The group after the first n batches in force, and after all of them.
At(n, g) == Fold(Blank, g, n)
Now(g) == At(Len(cur), g)

-----------------------------------------------------------------------------
(* Blocks. A power loss that cuts a write short leaves part of it zeros,    *)
(* "torn"; a "bad" block has none. "retired" stands for any record that is  *)
(* no file's first.                                                         *)

Zero == [k |-> "zero"]
Torn == [k |-> "torn"]
Bad == [k |-> "bad"]
Retired == [k |-> "retired"]
Summary(n) == [g \in Groups |->
    LET s == At(n, g)
    IN [first |-> s.first, base |-> s.base, last |-> LastIndex(s), tip |-> Tip(s),
        term |-> s.term]]
\* Everything a file's use wrote carries its sequence and incarnation, <<q, u>>.
First(id, end, n, no) == <<[k |-> "first", id |-> id, end |-> end, no |-> no, m |-> Summary(n)]>>
                     \o [b \in 1..(FirstBlocks - 1) |-> [k |-> "rest", id |-> id]]
Record(id, s, z, v, part) == [k |-> "record", id |-> id, s |-> s, z |-> z, v |-> v, part |-> part]
Seal(id, next) == [k |-> "seal", id |-> id, next |-> next]
Footer(id, no, end) == [k |-> "footer", id |-> id, no |-> no, end |-> end]
\* Whether x is of the use of the file that the first write in `row` began.
Of(row, x) == x.id[1] = row[0].id[1] /\ (Keeps("incarnation") => x.id[2] = row[0].id[2])

Write(tag, f, b, c) == [tag |-> tag, f |-> f, b |-> b, c |-> c]
Lay(image, w) == [image EXCEPT ![w.f] = [b \in Cells |->
    IF b >= w.b /\ b < w.b + Len(w.c) THEN w.c[b - w.b + 1] ELSE @[b]]]
Flying(tags) == \E w \in fly : w.tag \in tags
Issue(w) == fly' = fly \cup {w}
Complete(w) == /\ disk' = Lay(disk, w) /\ page' = Lay(page, w) /\ fly' = fly \ {w}

-----------------------------------------------------------------------------
(* What a start finds in an image of the files.                             *)

\* The files whose first write is whole, and the one of the highest sequence.
Named(im) == {f \in Files :
    /\ im[f][0].k = "first"
    /\ Keeps("whole_first_write") =>
         \A b \in Front \ {0} : im[f][b].k = "rest" /\ Of(im[f], im[f][b])}
Sequence(im, f) == im[f][0].id[1]
HeadOf(im) == CHOOSE f \in Named(im) : \A h \in Named(im) : Sequence(im, h) <= Sequence(im, f)

\* A record of this use of the file, where its write can have put it.
Intact(row, b) == row[b].k = "record" /\ Of(row, row[b]) /\ row[b].s <= b
\* The blocks of the whole write that begins at b, or 0.
Whole(row, b) ==
    LET ends == {n \in 1..CohortBlocks :
                   /\ b + n - 1 < End
                   /\ \A j \in 0..(n - 1) :
                        /\ Intact(row, b + j) /\ row[b + j].s = b
                        /\ row[b + j].z = (j = n - 1)}
    IN IF ends # {} THEN Least(ends)
       ELSE IF ~Keeps("whole_writes") /\ b < End /\ Intact(row, b) THEN 1
       ELSE 0
\* Where the head's content ends: at its first write that is not whole.
RECURSIVE Content(_, _)
Content(row, b) == LET n == Whole(row, b) IN IF n = 0 THEN b ELSE Content(row, b + n)
Sealed(row) == \E b \in Log : row[b].k = "seal" /\ Of(row, row[b])
\* The footers of a file, what they say, and which of them say least and
\* most. One that does not read says nothing, so it is the first written over.
Signed(row) == {b \in Footers : row[b].k = "footer" /\ Of(row, row[b])}
Says(row, b) == IF b \in Signed(row) THEN row[b].no * Blocks + row[b].end ELSE 0
Oldest(row) == CHOOSE b \in Footers : \A c \in Footers : Says(row, b) <= Says(row, c)
Newest(row) == CHOOSE b \in Footers : \A c \in Footers : Says(row, b) >= Says(row, c)
\* The highest number of a start that the head knows of.
Number(row) == Greatest({row[0].no} \cup {row[b].no : b \in Signed(row)})
\* What the head itself proves was durable, read past any damage.
Proven(row, end) ==
    LET stamps(upto) == {row[b].s : b \in {c \in FirstBlocks..upto : Intact(row, c)}}
    IN IF Keeps("read_past_damage")
       THEN Greatest({FirstBlocks} \cup stamps(End - 1) \cup {row[b].end : b \in Signed(row)})
       ELSE Greatest({FirstBlocks} \cup stamps(end - 1))
\* How the head ends, for whoever must tell a write a crash cut short from
\* one that was damaged. What was being written reaches as far as anything is
\* there, and one block past a record that does not end its write.
TailOf(row, end) ==
    LET there == {b \in end..(End - 1) : row[b].k # "zero"}
        claimed == {b + 1 : b \in {c \in there : Intact(row, c) /\ ~row[c].z}}
        upto == Smaller(Greatest(there \cup claimed), End - 1)
    IN IF there = {} THEN "unwritten"
       ELSE IF \E b \in end..upto : row[b].k \in {"zero", "torn"} THEN "torn"
       ELSE "damaged"

\* A file of the log as a start reads it: where its records end, and its row,
\* whose first block is only known by its use where it does not read.
Link(f, row, end) == [f |-> f, row |-> row, end |-> end]
\* Where the file was left for the one of sequence q, by its seals.
SealsTo(row, q) == {b \in Log : row[b].k = "seal" /\ row[b].id[1] = q - 1 /\ row[b].next = q}
\* The file before a link's. The link's first block says where it ends, or that
\* block is damaged and only the file's own seal does. Its first block names it,
\* or is damaged, and the seal where it ends does.
Preceding(im, link) ==
    LET q == link.row[0].id[1]
        told == link.row[0].k = "first"
        headed == {h \in Files : /\ im[h][0].k = "first" /\ Sequence(im, h) = q - 1
                                 /\ told \/ SealsTo(im[h], q) # {}}
        sealed == IF ~told THEN {}
                  ELSE {h \in Files : /\ im[h][0].k \notin {"first", "retired"}
                                      /\ link.row[0].end \in SealsTo(im[h], q)}
    IN IF headed # {}
       THEN LET h == CHOOSE h \in headed : TRUE
            IN <<Link(h, im[h], IF told THEN link.row[0].end ELSE Least(SealsTo(im[h], q)))>>
       ELSE IF sealed # {}
       THEN LET h == CHOOSE h \in sealed : TRUE end == link.row[0].end
            IN <<Link(h, [im[h] EXCEPT ![0] = [k |-> "lost", id |-> im[h][end].id]], end)>>
       ELSE <<>>
\* The files that join a link's without a gap, oldest first.
RECURSIVE Joined(_, _)
Joined(im, link) ==
    LET before == Preceding(im, link)
    IN IF before = <<>> THEN <<link>> ELSE Append(Joined(im, before[1]), link)

\* The records of batches that read back in a file, in order.
Readable(row, end) ==
    LET good == SelectSeq([b \in 1..(end - 1) |-> b],
                          LAMBDA b : b \in Log /\ Intact(row, b))
    IN [j \in DOMAIN good |-> row[good[j]]]

\* A group's first needed index and the entry before it: the head's summary,
\* moved by each snapshot the head tells of.
Need(m, rs, g) ==
    LET taken == SelectSeq(rs, LAMBDA r : all[r.v].k = "taken" /\ all[r.v].g = g)
    IN IF taken = <<>> THEN [first |-> m[g].first, base |-> m[g].base]
       ELSE [first |-> all[Last(taken).v].at + 1, base |-> all[Last(taken).v].p]

\* The pass over the files, for one group. `ids` are the entries found from
\* the first needed index on without a gap; `last`, `tip` and `term` are what
\* the summaries and records read so far say of the group.
Take(need, s, i, v, g) ==
    LET kept == IF i <= need.first THEN <<>>
                ELSE SubSeq(s.ids, 1, Smaller(i - need.first, Len(s.ids)))
        before == IF kept = <<>> THEN need.base ELSE Last(kept)
        joins == /\ i >= need.first /\ Len(kept) = i - need.first
                 /\ Keeps("chain") => all[v].e[g].p = before
    IN [s EXCEPT !.ids = IF joins THEN Append(kept, v) ELSE kept, !.last = i, !.tip = v]
RECURSIVE TakeAll(_, _, _, _, _)
TakeAll(need, s, i, c, g) ==
    IF c = <<>> THEN s ELSE TakeAll(need, Take(need, s, i, Head(c), g), i + 1, Tail(c), g)
\* Which block of a pair holds a group's entry.
PartOf(o, g) == Cardinality({h \in 1..g : o.e[h].i > 0})
Pass(need, s, r, g) ==
    LET o == all[r.v]
    IN IF o.e[g].i > 0
       THEN IF o.k = "pair" /\ r.part # PartOf(o, g) THEN s
            ELSE [Take(need, s, o.e[g].i, r.v, g) EXCEPT !.term = o.e[g].t]
       ELSE IF o.g # g THEN s
       ELSE CASE o.k = "carry" -> TakeAll(need, s, o.at, o.c, g)
            []   o.k = "taken" /\ o.at >= s.last -> [s EXCEPT !.last = o.at, !.tip = o.p]
            []   OTHER -> s
RECURSIVE PassAll(_, _, _, _)
PassAll(need, s, rs, g) ==
    IF rs = <<>> THEN s ELSE PassAll(need, Pass(need, s, Head(rs), g), Tail(rs), g)
\* The head's summary says what the group was there, which the entries found have
\* to come to. What an older file's says is not looked at.
Meet(s, m) == [ids |-> s.ids, last |-> m.last, tip |-> IF Keeps("chain") THEN m.tip ELSE s.tip,
               term |-> m.term]
RECURSIVE Over(_, _, _, _)
Over(need, s, links, g) ==
    IF links = <<>> THEN s
    ELSE LET row == links[1].row
             met == IF Len(links) = 1 THEN Meet(s, row[0].m[g]) ELSE s
         IN Over(need, PassAll(need, met, Readable(row, links[1].end), g), Tail(links), g)

\* What a start reads and what it makes of it. It refuses when the head's
\* seal names a file that is gone, when the head is damaged below what was
\* durable, or when a group's entries are not all there.
Nothing == [refused |-> TRUE, joined |-> <<>>, end |-> 0, tail |-> "", g |-> <<>>]
Find(im) ==
    IF Named(im) = {} THEN Nothing
    ELSE
    LET h == HeadOf(im)
        row == im[h]
        end == Content(row, FirstBlocks)
        joined == Joined(im, Link(h, row, end))
        records == Readable(row, end)
        need == [g \in Groups |-> Need(row[0].m, records, g)]
        \* The pass begins at the newest file that every group's needed
        \* entries were written after, or at the oldest that joins.
        enough == {j \in DOMAIN joined :
                     /\ joined[j].f \in Named(im)
                     /\ \A g \in Groups : joined[j].row[0].m[g].last < need[g].first}
        from == IF enough = {} THEN 1 ELSE Greatest(enough)
        start == [ids |-> <<>>, last |-> 0, tip |-> 0, term |-> 0]
        pass == [g \in Groups |->
                   Over(need[g], start, SubSeq(joined, from, Len(joined)), g)]
        whole == \A g \in Groups :
                   /\ need[g].first + Len(pass[g].ids) - 1 = pass[g].last
                   /\ Keeps("chain") =>
                        pass[g].tip = IF pass[g].ids = <<>> THEN need[g].base ELSE Last(pass[g].ids)
    IN [refused |-> Sealed(row) \/ end < Proven(row, end) \/ ~whole,
        joined |-> [j \in DOMAIN joined |-> joined[j].f], end |-> end, tail |-> TailOf(row, end),
        g |-> [g \in Groups |-> [first |-> need[g].first, base |-> need[g].base,
                                 ids |-> pass[g].ids, term |-> pass[g].term]]]

\* A start serves what the first n batches in force left.
Serves(n) == \A g \in Groups : found.g[g] = At(n, g)

-----------------------------------------------------------------------------
(* Room. Accepted batches not yet written are placed in order, each as if   *)
(* alone in its write, with a block kept for the seal of every file.        *)
(* No crash takes room: what a start writes goes over what one wrote.       *)

Queue == [j \in 1..(Len(cur) - issued) |-> Size(cur[issued + j])]
Fits(p, size) == p + size + 1 <= End
\* The files the batches take from the free ones.
RECURSIVE Taken(_, _)
Taken(p, sizes) ==
    IF sizes = <<>> THEN 0
    ELSE IF Fits(p, Head(sizes)) THEN Taken(p + Head(sizes), Tail(sizes))
    ELSE 1 + Taken(FirstBlocks + Head(sizes), Tail(sizes))
\* The free files a proposal leaves alone: one for what frees the journal, the
\* groups' own records, and an ordinary one another for the commands that
\* free space on the device, which a snapshot may be waiting for.
Kept(kind) == IF ~Keeps("last_file_kept") THEN 0
              ELSE IF kind = "freeing" \/ ~Keeps("freeing_file_kept") THEN 1 ELSE 2
Free == Cardinality(free)
HasRoom(kind, size) ==
    /\ IF Keeps("room_counted") THEN Taken(pos, Append(Queue, size)) <= Free - Kept(kind)
       ELSE Free >= Kept(kind)      \* the files free now, not those it takes
    \* Left out: two files free when an ordinary one comes, whatever it leaves.
    /\ ~Keeps("freeing_file_kept") /\ kind # "freeing" => Free >= 2

-----------------------------------------------------------------------------
Running == phase = "run"
NoCut == [old |-> 0, end |-> 0]
\* The writes that make a freed file zeros again.
Zeroing == (IF Keeps("name_retired_first") THEN <<"name">> ELSE <<>>)
           \o (IF Keeps("front_zeroed_last") THEN <<"body", "front">> ELSE <<"front", "body">>)

\* A journal begins empty, or with its first files full and answered, so that a
\* small check reaches what a full one does. A full file holds batches of every
\* group there is, or of the first two.
Wide == Smaller(GroupCount, 2)          \* the blocks of one of them,
Each == (End - FirstBlocks - 1) \div Wide    \* how many a file holds,
FullTo == FirstBlocks + Each * Wide     \* and where they end
Begun == Filled * Each
Used == Greatest({1, Filled})
ASSUME Filled < FileCount
Full(f, b) ==
    LET n == b - FirstBlocks part == n % Wide
    IN CASE b \in Front ->
                First(<<f, 0>>, IF f = 1 THEN 0 ELSE FullTo, (f - 1) * Each, 1)[b + 1]
       []   b \in FirstBlocks..(FullTo - 1) ->
                Record(<<f, 0>>, b - part, part = Wide - 1, (f - 1) * Each + (n \div Wide) + 1,
                       part + 1)
       []   b = FullTo /\ f < Filled -> Seal(<<f, 0>>, f + 1)
       []   b = End /\ f = Filled -> Footer(<<f, 0>>, 1, FullTo)
       []   OTHER -> Zero
Init ==
    /\ all = [v \in 1..Begun |->
                Entries(IF Wide = 1 THEN "single" ELSE "pair", 1..Wide,
                        [h \in 1..Wide |-> [i |-> v, t |-> 1, p |-> v - 1]])]
    /\ cur = [v \in 1..Begun |-> v]
    /\ issued = Begun /\ durable = Begun /\ answered = Begun /\ certified = Begun
    /\ disk = [f \in Files |-> [b \in Cells |->
                 IF f > Used \/ (Filled = 0 /\ b \notin Front) THEN Zero ELSE Full(f, b)]]
    /\ page = disk /\ fly = {}
    /\ run = [f \in 1..Used |-> f] /\ seqno = Used /\ use = 0 /\ cut = NoCut
    /\ pos = IF Filled = 0 THEN FirstBlocks ELSE FullTo
    /\ free = Files \ (1..Used) /\ dirty = <<>> /\ retiring = 1
    /\ phase = "run" /\ found = Nothing
    /\ life = 1
    /\ carry = [g \in Groups |-> <<>>] /\ snap = [g \in Groups |-> 0]
    /\ room = (DeviceFills = 0) /\ fills = Greatest({0, DeviceFills - 1})
    /\ crashes = 0 /\ damage = 0 /\ hurt = FALSE

-----------------------------------------------------------------------------
(* Acceptance: one step that numbers a batch and joins it to the queue.     *)

Accept(o) == /\ all' = Append(all, o) /\ cur' = Append(cur, Len(all) + 1)
             /\ UNCHANGED <<issued, durable, answered, certified>>
\* A group has one batch of its own at a time, until it is answered.
Owes(g) == \E j \in (answered + 1)..Len(cur) : all[cur[j]].g = g

\* A device with no room is relieved by a command that frees some, whatever
\* else was proposed; it is no perturbation, and one is waited for at a time.
Relief == ~room /\ \A j \in (answered + 1)..Len(cur) : all[cur[j]].k # "freeing"
Proposed == Cardinality({v \in DOMAIN all : all[v].k \in {"single", "pair", "overwrite"}}) - Begun
May(kind) == /\ kind \in Kinds
             /\ IF kind = "freeing" THEN Relief ELSE Proposed < MaxProposals

\* The leader of a later term is another replica. Whatever it sent, the group's
\* terms are above Elsewhere from then on.
Elsewhere == 100
Term(s) == life + (IF s.term > Elsewhere THEN Elsewhere ELSE 0)
Offer(kind, S, e) ==
    /\ Running /\ HasRoom(kind, Cardinality(S))
    /\ Accept(Entries(kind, S, e))
    /\ UNCHANGED <<files, set, phase, found, owners, bounds>>
Propose(kind, S, e) == May(kind) /\ Offer(kind, S, e)
NextEntry(g) == LET s == Now(g) IN [i |-> LastIndex(s) + 1, p |-> Tip(s), t |-> Term(s)]
Single(g) == Propose("single", {g}, [h \in {g} |-> NextEntry(h)])
Freeing(g) == Propose("freeing", {g}, [h \in {g} |-> NextEntry(h)])
Pair == GroupCount >= 2 /\ Propose("pair", {1, 2}, [h \in {1, 2} |-> NextEntry(h)])
\* The leader of a later term replaces a group's entries from an index above
\* its snapshot. Once is enough.
Overwrite(g) ==
    /\ \A v \in DOMAIN all : all[v].k # "overwrite"
    /\ LET s == Now(g)
       IN \E i \in Greatest({s.first, snap[g] + 1})..LastIndex(s) :
            LET p == IF i = s.first THEN s.base ELSE s.ids[i - s.first]
            IN Propose("overwrite", {g}, [h \in {g} |-> [i |-> i, t |-> Elsewhere + life, p |-> p]])

-----------------------------------------------------------------------------
(* The writer: one write of accepted batches at a time.                     *)

Waiting == issued < Len(cur)
Idle == ~Flying({"cohort", "footer", "first"})
RECURSIVE Cohort(_, _)
Cohort(sizes, left) ==
    IF sizes = <<>> \/ Head(sizes) > left THEN 0 ELSE 1 + Cohort(Tail(sizes), left - Head(sizes))
RECURSIVE Encode(_)
Encode(vs) ==
    IF vs = <<>> THEN <<>>
    ELSE LET n == Size(Head(vs))
         IN [j \in 1..n |-> Record(<<seqno, use>>, pos, Len(vs) = 1 /\ j = n, Head(vs), j)]
            \o Encode(Tail(vs))
\* A cohort takes the batches that fit the head's rest, and the head is left when
\* the next batch does not. Leaving it for a whole cohort would waste room that
\* was counted for its first batches.
RECURSIVE Sum(_)
Sum(sizes) == IF sizes = <<>> THEN 0 ELSE Head(sizes) + Sum(Tail(sizes))
Wanted == IF Keeps("cohort_trimmed") THEN Head(Queue)
          ELSE Sum(SubSeq(Queue, 1, Cohort(Queue, CohortBlocks)))
IssueCohort ==
    /\ Running /\ Waiting /\ Idle /\ Fits(pos, Wanted)
    /\ cut = NoCut \/ pos = FirstBlocks     \* a file's first goes beside the seal
    /\ LET n == Cohort(Queue, Smaller(CohortBlocks, End - 1 - pos))
           c == Encode(SubSeq(cur, issued + 1, issued + n))
       IN /\ Issue(Write("cohort", Last(run), pos, c))
          /\ issued' = issued + n /\ pos' = pos + Len(c)
    /\ UNCHANGED <<disk, page, all, cur, durable, answered, certified, run, seqno, use, cut,
                   free, dirty, retiring, phase, found, owners, bounds>>

\* The first n batches are answered, and one of them may have freed the device.
Answer(n) ==
    /\ answered' = n
    /\ room' = (room \/ \E j \in (answered + 1)..n : all[cur[j]].k = "freeing")

\* Its records say that everything before them was durable.
CohortDone ==
    /\ Running
    /\ \E w \in fly : w.tag = "cohort" /\ Complete(w)
    /\ durable' = issued /\ certified' = durable
    /\ IF cut = NoCut \/ ~Keeps("answer_after_seal") THEN Answer(issued)
       ELSE UNCHANGED <<answered, room>>
    /\ UNCHANGED <<all, cur, issued, set, phase, found, life, carry, snap, fills, bounds>>

(* A cut: a free file's first write, then the old file's seal beside the    *)
(* new one's first cohort. Nothing in the new file is answered before both. *)
SealOf(old, end) == Write("seal", old, end, <<Seal(page[old][0].id, seqno')>>)
Begin(f) ==
    /\ Running /\ Waiting /\ Idle /\ cut = NoCut /\ ~Fits(pos, Wanted) /\ f \in free
    /\ seqno' = seqno + 1 /\ use' = crashes /\ pos' = FirstBlocks
    /\ cut' = [old |-> Last(run), end |-> pos]
    /\ fly' = fly \cup {Write("first", f, 0, First(<<seqno', use'>>, pos, issued, life))}
                  \cup (IF Keeps("seal_after_first") THEN {} ELSE {SealOf(Last(run), pos)})
    /\ run' = Append(run, f) /\ free' = free \ {f}
    /\ UNCHANGED <<disk, page, log, dirty, retiring, phase, found, owners, bounds>>
\* Which of them does not matter: they are all zeros.
IssueFirst == free # {} /\ Begin(Least(free))
FirstDone ==
    /\ Running
    /\ \E w \in fly :
        /\ w.tag = "first" /\ disk' = Lay(disk, w) /\ page' = Lay(page, w)
        /\ seqno' = seqno
        /\ fly' = (fly \ {w}) \cup
                    (IF Keeps("seal_after_first") THEN {SealOf(cut.old, cut.end)} ELSE {})
    /\ certified' = durable         \* the new file says where the old one ends
    /\ UNCHANGED <<all, cur, issued, durable, answered, run, use, pos, cut, free, dirty,
                   retiring, phase, found, owners, bounds>>
SealDone ==
    /\ Running /\ ~Flying({"first"})
    /\ \E w \in fly : w.tag = "seal" /\ Complete(w)
    /\ cut' = NoCut /\ Answer(durable)
    /\ UNCHANGED <<all, cur, issued, durable, certified, run, seqno, use, pos, free, dirty,
                   retiring, phase, found, life, carry, snap, fills, bounds>>

(* A quiet journal writes how far it is durable. Which footer a crash       *)
(* destroys does not matter: what it said, the other or the records after   *)
(* it say.                                                                  *)
FooterAt(b, end) == Write("footer", Last(run), b, <<Footer(<<seqno, use>>, life, end)>>)
IssueFooter ==
    /\ Running /\ ~Waiting /\ Idle /\ cut = NoCut /\ certified < durable
    /\ IF Keeps("certification")
       THEN Issue(FooterAt(Oldest(page[Last(run)]), pos)) /\ UNCHANGED certified
       ELSE certified' = durable /\ UNCHANGED fly
    /\ UNCHANGED <<disk, page, all, cur, issued, durable, answered, set, phase, found, owners,
                   bounds>>
FooterDone ==
    /\ Running
    /\ \E w \in fly : w.tag = "footer" /\ Complete(w)
    /\ certified' = durable
    /\ UNCHANGED <<all, cur, issued, durable, answered, set, phase, found, owners, bounds>>

-----------------------------------------------------------------------------
(* Reclamation. From half the files in use the groups that hold up the      *)
(* oldest are carried forward or snapshotted; then it is freed and zeroed.  *)

\* A file in use as the journal knows it: one whose first block was damaged
\* before the start is known by its seal, and holds what it held.
Known(f) == LET row == disk[f] seals == {b \in Log : row[b].k = "seal"}
            IN IF row[0].k = "first" \/ seals = {} THEN row
               ELSE [row EXCEPT ![0] = [k |-> "lost", id |-> row[Greatest(seals)].id]]
Holds(f, g, v) == Known(f)[0].k \in {"first", "lost"} /\ \E b \in Log :
    LET x == disk[f][b]
    IN /\ x.k = "record" /\ Of(Known(f), x)
       /\ x.v = v \/ (all[x.v].k = "carry" /\ all[x.v].g = g /\ v \in Range(all[x.v].c))
\* A group's entry that no file but the oldest holds.
HoldsUp(s, g) == \E v \in Range(s.ids) : \A j \in 2..Len(run) : ~Holds(run[j], g, v)

\* One file at a time, so that the last free file holds the records of one
\* reclaim only. A crash can bring back a freed file that is not zeroed yet, with
\* a carried copy damaged since: the copy is written again in that last file,
\* where its group has none. If its copy there is damaged, the start refuses it as
\* proven or zeroes its block. So a group has at most one record there.
Reclaims == /\ Running /\ cut = NoCut /\ Len(run) >= 2 /\ Len(run) >= Half
            /\ Keeps("one_at_a_time") => dirty = <<>>
\* For its memory any group is carried whose entries lie in more records than a
\* carry makes, whatever file they are in, and one that is snapshotted then too.
Relieves == ForMemory /\ Running /\ cut = NoCut /\ dirty = <<>>
Together(g) == \E v \in Range(cur) :
    all[v].k = "carry" /\ all[v].g = g /\ all[v].c = Now(g).ids
ReadCarry(g) ==
    /\ \/ Reclaims /\ g \notin Heavy /\ HoldsUp(Now(g), g)
       \/ Relieves /\ Len(Now(g).ids) >= 2 /\ ~Together(g)
    /\ carry[g] = <<>> /\ ~Owes(g) /\ At(durable, g) = Now(g)
    /\ carry' = [carry EXCEPT ![g] = Now(g).ids]
    /\ UNCHANGED <<files, log, set, phase, found, life, snap, room, fills, bounds>>
\* Dropped, and read again, if the group's entries are no longer those read:
\* a carry replaces everything from its first index on.
AppendCarry(g) ==
    /\ Running /\ carry[g] # <<>>
    /\ carry' = [carry EXCEPT ![g] = <<>>]
    /\ IF Now(g).ids = carry[g] \/ ~Keeps("carry_checked")
       THEN Accept(Own("carry", g, Now(g).first, 0, carry[g]))
       ELSE UNCHANGED log
    /\ UNCHANGED <<files, set, phase, found, life, snap, room, fills, bounds>>
\* The answered entries that nothing accepted since replaces: only such ones
\* can be committed, and a snapshot holds no others.
Settled(g) ==
    LET was == At(answered, g).ids is == Now(g).ids
    IN Cardinality({j \in 1..Smaller(Len(was), Len(is)) : was[j] = is[j]})
\* A snapshot whose files are durable and read back.
TakeSnapshot(g) ==
    /\ \/ Reclaims /\ HoldsUp(At(durable, g), g)
       \/ Relieves
    /\ room /\ g \in Heavy /\ snap[g] = 0 /\ ~Owes(g) /\ Settled(g) > 0
    /\ snap' = [snap EXCEPT ![g] = Now(g).first + Settled(g) - 1]
    /\ room' = (fills = 0) /\ fills' = Greatest({0, fills - 1})
    /\ UNCHANGED <<files, log, set, phase, found, life, carry, bounds>>
AppendTaken(g) ==
    /\ Running /\ snap[g] > 0
    /\ snap' = [snap EXCEPT ![g] = 0]
    /\ LET s == Now(g) IN Accept(Own("taken", g, snap[g], s.ids[snap[g] - s.first + 1], <<>>))
    /\ UNCHANGED <<files, set, phase, found, life, carry, room, fills, bounds>>

\* Not while a cut leaves it: nothing yet proves the file that is to follow it.
FreeOldest ==
    /\ Running /\ (Keeps("not_during_a_cut") => cut = NoCut) /\ Len(run) >= 2
    /\ \A g \in Groups : ~HoldsUp(IF Keeps("free_when_durable") THEN At(durable, g) ELSE Now(g), g)
    /\ run' = Tail(run)
    /\ IF Keeps("zeroed_before_reuse")
       THEN dirty' = Append(dirty, Head(run)) /\ UNCHANGED free
       ELSE free' = free \cup {Head(run)} /\ UNCHANGED dirty
    /\ UNCHANGED <<files, log, seqno, use, pos, cut, retiring, phase, found, owners, bounds>>
\* Three writes, each durable before the next. The first block is written over
\* first, so that no start takes a file that has lost its seal for the head;
\* it is zeroed last, so that a file that begins with zeros is zeros.
IssueZeros ==
    /\ Running /\ dirty # <<>> /\ ~Flying(Range(Zeroing))
    /\ LET f == Head(dirty) tag == Zeroing[retiring]
       IN Issue(CASE tag = "name" -> Write(tag, f, 0, <<Retired>>)
                []   tag = "body" -> Write(tag, f, 1, [b \in 1..(Blocks - 1) |-> Zero])
                []   OTHER -> Write(tag, f, 0, <<Zero>>))
    /\ UNCHANGED <<disk, page, log, set, phase, found, owners, bounds>>
ZerosDone ==
    /\ Running
    /\ \E w \in fly : w.tag \in Range(Zeroing) /\ Complete(w)
    /\ IF retiring = Len(Zeroing)
       THEN free' = free \cup {Head(dirty)} /\ dirty' = Tail(dirty) /\ retiring' = 1
       ELSE retiring' = retiring + 1 /\ UNCHANGED <<free, dirty>>
    /\ UNCHANGED <<log, run, seqno, use, pos, cut, phase, found, owners, bounds>>

-----------------------------------------------------------------------------
(* Crashes. What only the process knew is gone.                              *)

Stop ==
    /\ crashes < MaxCrashes /\ crashes' = crashes + 1
    /\ phase \notin {"down", "refused"} /\ phase' = "down"
    /\ found' = Find(page')
    /\ fly' = {} /\ issued' = 0 /\ durable' = 0
    /\ run' = <<>> /\ seqno' = 0 /\ use' = 0 /\ pos' = 0 /\ cut' = NoCut
    /\ free' = {} /\ dirty' = <<>> /\ retiring' = 1
    /\ life' = 0
    /\ carry' = [g \in Groups |-> <<>>] /\ snap' = [g \in Groups |-> 0]
    /\ UNCHANGED <<all, cur, answered, certified, room, fills, damage, hurt>>

RECURSIVE LayAll(_, _)
LayAll(image, ws) ==
    IF ws = {} THEN image
    ELSE LET w == CHOOSE w \in ws : TRUE IN LayAll(Lay(image, w), ws \ {w})
Target == LayAll(page, fly)
Unlike(a, b) == {<<f, x>> \in Files \X Cells : a[f][x] # b[f][x]}
\* Power is lost: each block that is not durable is kept, lost or cut short.
Short(old, new) == IF {"zero", "torn"} \cap {old.k, new.k} # {} THEN Torn ELSE Bad
Fates == IF CrashKeeps THEN {"kept"}
         ELSE {"kept", "lost", "short"} \cup (IF Garbles THEN {"garbled"} ELSE {})
LosePower(fate) ==
    /\ disk' = [f \in Files |-> [b \in Cells |->
                    IF <<f, b>> \notin DOMAIN fate THEN disk[f][b]
                    ELSE CASE fate[<<f, b>>] = "kept" -> Target[f][b]
                         []   fate[<<f, b>>] = "lost" -> disk[f][b]
                         []   fate[<<f, b>>] = "garbled" -> Bad
                         []   OTHER -> Short(disk[f][b], Target[f][b])]]
    /\ page' = disk'
    /\ Stop
PowerLoss == \E fate \in [Unlike(Target, disk) -> Fates] : LosePower(fate)
\* The process dies: any part of what it was writing may be there for a start to
\* read back, and nothing says that it is durable.
Die(given) ==
    /\ page' = [f \in Files |-> [b \in Cells |->
                    IF <<f, b>> \in given THEN Target[f][b] ELSE page[f][b]]]
    /\ UNCHANGED disk
    /\ Stop
ProcessDeath == ~CrashKeeps /\ \E given \in SUBSET Unlike(Target, page) : Die(given)
\* A durable block no longer reads back as it was written.
Strike(f, b, as) ==
    /\ phase = "down" /\ damage < MaxDamage /\ damage' = damage + 1 /\ hurt' = TRUE
    /\ page[f][b] = disk[f][b] /\ disk[f][b] # as
    /\ disk' = [disk EXCEPT ![f][b] = as] /\ page' = [page EXCEPT ![f][b] = as]
    /\ found' = Find(page')
    /\ UNCHANGED <<fly, log, set, phase, owners, crashes>>
Damage == \E f \in Files, b \in Cells, as \in {Bad, Zero} : Strike(f, b, as)

-----------------------------------------------------------------------------
(* A start. It reads, repairs the head it goes on in, and only then serves: *)
(* what it read may be what a dead process left readable and not durable,   *)
(* and what follows it may be a write a crash cut short. It takes no file,  *)
(* so a full journal starts.                                                *)

\* The head is durable before a seal names it: a seal that outlived the file
\* it names would be read as that file lost.
Steps == IF Keeps("head_flushed_before_seal")
         THEN <<"zeros", "flush", "seal", "flush_old", "footer">>
         ELSE <<"seal", "zeros", "flush", "flush_old", "footer">>
Step(name) == phase = name
Advance == phase' = Steps[(CHOOSE j \in DOMAIN Steps : Steps[j] = phase) + 1]

Refuse == /\ phase = "down" /\ found.refused /\ phase' = "refused"
          /\ UNCHANGED <<files, log, set, found, owners, bounds>>
Read ==
    /\ phase = "down" /\ ~found.refused
    /\ \E n \in 0..Len(cur) :
        /\ Serves(n) /\ \A m \in (n + 1)..Len(cur) : ~Serves(m)
        /\ cur' = SubSeq(cur, 1, n) /\ issued' = n /\ durable' = n
    /\ run' = found.joined /\ pos' = found.end
    /\ LET row == page[Last(found.joined)]
       IN /\ seqno' = row[0].id[1] /\ use' = row[0].id[2]
          /\ life' = Number(row) + (IF Keeps("new_term") THEN 1 ELSE 0)
    \* A file not in use is zeros if all that a first write can take of it is; any
    \* other is zeroed whole, whatever it holds.
    /\ LET span == IF Keeps("whole_first_write") THEN Front ELSE {0}
           zeros == {f \in Files \ Range(found.joined) : \A b \in span : page[f][b] = Zero}
       IN /\ free' = zeros
          /\ dirty' = SelectSeq([f \in Files |-> f],
                                LAMBDA f : f \notin zeros /\ f \notin Range(found.joined))
    /\ phase' = Steps[1] /\ found' = Nothing
    /\ UNCHANGED <<files, all, answered, certified, cut, retiring, carry, snap, room, fills,
                   bounds>>

Row(image, f, S) == [image EXCEPT ![f] = [b \in Cells |-> IF b \in S THEN page[f][b] ELSE @[b]]]
Flushed == {b \in Cells : IF b \in pos..(End - 1) THEN Keeps("zeros_flushed")
                           ELSE Keeps("last_write_flushed")}
StartZeros ==
    /\ Step("zeros") /\ Advance
    /\ page' = [page EXCEPT ![Last(run)] =
                  [b \in Cells |-> IF b \in pos..(End - 1) THEN Zero ELSE @[b]]]
    /\ UNCHANGED <<disk, fly, log, set, found, owners, bounds>>
StartFlush ==
    /\ Step("flush") /\ Advance
    /\ disk' = Row(disk, Last(run), Flushed)
    /\ UNCHANGED <<page, fly, log, set, found, owners, bounds>>
\* A cut that a crash ended before its seal is ended here.
Previous == run[Len(run) - 1]
IssueStartSeal ==
    /\ Step("seal") /\ fly = {}
    /\ IF Len(run) >= 2 /\ SealsTo(page[Previous], seqno) = {} /\ Keeps("seal_written")
       THEN /\ Issue(Write("seal", Previous, page[Last(run)][0].end,
                          <<Seal(page[Previous][0].id, seqno)>>))
            /\ UNCHANGED phase
       ELSE Advance /\ UNCHANGED fly
    /\ UNCHANGED <<disk, page, log, set, found, owners, bounds>>
StartSealDone ==
    /\ Step("seal") /\ \E w \in fly : Complete(w)
    /\ Advance
    /\ UNCHANGED <<log, set, found, owners, bounds>>
\* So is a seal that a dead process left readable.
StartFlushOld ==
    /\ Step("flush_old") /\ Advance
    /\ disk' = IF Len(run) >= 2 /\ Keeps("previous_flushed") THEN Row(disk, Previous, Cells)
               ELSE disk
    /\ UNCHANGED <<page, fly, log, set, found, owners, bounds>>

\* Every footer takes the start's number, the oldest first, so that what was proven
\* is said by one of them whenever a crash comes.
Agreed(row) ==
    LET same == {b \in Signed(row) : row[b].no = life
                                      /\ (Keeps("certification") => row[b].end = pos)}
    IN CASE ~Keeps("number_durable_first") -> TRUE
       []   ~Keeps("number_in_every_footer") -> same # {}
       []   OTHER -> same = Footers
\* Left out: a start that goes on in a new file, and so waits for a free one.
Placed == Keeps("goes_on_in_head") \/ free # {}
IssueStartFooter ==
    /\ Step("footer") /\ fly = {} /\ Placed
    /\ LET row == page[Last(run)]
       IN /\ ~Agreed(row)
          /\ Issue(FooterAt(IF Keeps("oldest_footer_first") THEN Oldest(row) ELSE Newest(row),
                          IF Keeps("certification") THEN pos ELSE FirstBlocks))
    /\ UNCHANGED <<disk, page, log, set, phase, found, owners, bounds>>
StartFooterDone ==
    /\ Step("footer") /\ \E w \in fly : Complete(w)
    /\ UNCHANGED <<log, set, phase, found, owners, bounds>>
Serve ==
    /\ Step("footer") /\ fly = {} /\ Placed /\ Agreed(page[Last(run)])
    /\ phase' = "run" /\ Answer(durable) /\ certified' = durable
    /\ damage' = 0
    /\ UNCHANGED <<files, all, cur, issued, durable, set, found, life, carry, snap, fills,
                   crashes, hurt>>

-----------------------------------------------------------------------------
\* Nothing to do, or waiting for a file that may never come, which RoomHeld,
\* BoundMoves and StartsEnd forbid. Any other state without a step is stuck.
Rest ==
    /\ \/ phase = "refused"
       \/ Running /\ fly = {} /\ dirty = <<>> /\ (Waiting => ~Fits(pos, Wanted) /\ free = {})
       \/ Step("footer") /\ fly = {} /\ ~Placed
    /\ UNCHANGED vars

Proposing == \/ \E g \in Groups : Single(g) \/ Overwrite(g) \/ Freeing(g)
             \/ Pair
Writing == \/ IssueCohort \/ CohortDone \/ IssueFirst \/ FirstDone \/ SealDone
           \/ IssueFooter \/ FooterDone
Reclaiming == \/ \E g \in Groups : \/ ReadCarry(g) \/ AppendCarry(g)
                                   \/ TakeSnapshot(g) \/ AppendTaken(g)
              \/ FreeOldest \/ IssueZeros \/ ZerosDone
Starting == \/ Refuse \/ Read \/ StartZeros \/ StartFlush \/ IssueStartSeal \/ StartSealDone
            \/ StartFlushOld \/ IssueStartFooter \/ StartFooterDone \/ Serve
Next == \/ Proposing \/ Writing \/ Reclaiming \/ Starting
        \/ PowerLoss \/ ProcessDeath \/ Damage \/ Rest
Spec == Init /\ [][Next]_vars

\* The journal takes its own steps while there are any, and a full device is
\* relieved. Proposals, crashes and damage may never come. The condition is one
\* over all those steps: none is promised its turn before the others.
Relieving == \E g \in Groups : Freeing(g)
FairSpec == Spec /\ WF_vars(Writing \/ Reclaiming \/ Starting \/ Relieving)

=============================================================================
