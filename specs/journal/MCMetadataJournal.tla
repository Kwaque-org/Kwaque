------------------------- MODULE MCMetadataJournal --------------------------
(***************************************************************************)
(* What is checked of MetadataJournal. A start's properties are judged     *)
(* while the shard is down, on what a start would find.                    *)
(***************************************************************************)
EXTENDS MetadataJournal

Down == phase = "down"
Served == Down /\ ~found.refused
\* Nothing was damaged since the last start that served: what one passed over it
\* repaired, or nobody needs.
Unhurt == damage = 0
\* Nothing ever was: garbage may stay in a file that nobody needs.
Healthy == ~hurt
\* The group is what some batch from the lo-th on left it.
Since(g, lo) == \E n \in lo..Len(cur) : found.g[g] = At(n, g)

\* With nothing damaged a start finds every answered entry.
AnsweredSurvives == Served /\ Unhurt => \A g \in Groups : Since(g, answered)
\* With a block damaged it finds every certified one, or refuses.
CertifiedDamageRefused == Served /\ ~Unhurt => \A g \in Groups : Since(g, certified)
\* It serves no entry that was not accepted, nor one that was replaced.
NoneInvented == Served => \A g \in Groups : Since(g, 0)
\* All groups are what the same batches left them: no batch is there in part.
BatchWhole == Served => \E n \in 0..Len(cur) : Serves(n)
\* With nothing damaged no start refuses, however full the journal, and none
\* takes a write that a crash cut short for a damaged one, unless a crash garbles.
HealthyStarts == Down /\ Unhurt => ~found.refused
HealthyTail == Served /\ Healthy /\ ~Garbles => found.tail # "damaged"

\* No two entries of a group share index and term.
IndexTermUnique ==
    \A v, w \in DOMAIN all : v < w =>
        \A g \in Groups : LET a == all[v].e[g] b == all[w].e[g]
                          IN a.i > 0 => ~(a.i = b.i /\ a.t = b.t)

\* The head knows a number as high as any a start served under. A number given out
\* twice need not meet a lost entry at the same index, so this is checked itself.
NumberKept == Served => \A v \in DOMAIN all, g \in Groups :
    all[v].e[g].i > 0 => all[v].e[g].t % Elsewhere <= Number(page[HeadOf(page)])

\* What was accepted has its room: in the head, or in files that are free or
\* being zeroed, which waits for nothing.
RoomHeld == Running => Taken(pos, Queue) <= Free + Len(dirty)
\* No proposal takes the files kept from it.
LastFileKept ==
    Running => \A j \in DOMAIN Queue :
        LET kind == all[cur[issued + j]].k
        IN kind \in {"single", "pair", "overwrite", "freeing"} =>
             Taken(pos, SubSeq(Queue, 1, j)) <=
                 Free - (IF kind = "freeing" THEN 1 ELSE 2)
\* A cut takes a file that reads as zeros and whose body is zeros for good; its
\* first block is the one the cut writes first. A file whose first blocks were
\* damaged to zeros is taken as it is: its old records are of another use.
CutMeetsZeros == Running /\ Healthy => \A f \in free, b \in Cells :
    page[f][b] = Zero /\ (b > 0 => disk[f][b] = Zero)
\* A file that holds an answered entry is named by the seal before it.
SealNamesHead == Running /\ Len(run) >= 2 =>
    LET row == disk[Last(run)]
        held == row[0].k = "first" /\ \E b \in Log, j \in 1..answered :
                   row[b].k = "record" /\ Of(row, row[b]) /\ row[b].v = cur[j]
        old == page[Previous]
    IN held => /\ SealsTo(disk[Previous], seqno) # {}
               /\ old[0].k = "first" => Seal(old[0].id, seqno) \in {disk[Previous][b] : b \in Log}

\* Whoever waits for room is let in: there is always room again.
BoundMoves == []<>(Running => HasRoom("single", 1) /\ (GroupCount > 1 => HasRoom("pair", 2)))
\* Every start ends.
StartsEnd == phase \notin {"run", "refused"} ~> phase \in {"run", "refused"}

\* For random walks. A walk draws an action, then one of its outcomes, so crashes
\* would come first, to a journal that holds nothing: one that runs has to have
\* accepted some batches, and every other crash may interrupt a start.
Ripe == IF Running THEN Len(all) >= 10 * (crashes + 1) ELSE crashes % 2 = 1
WalkSpec == Init /\ [][\/ Proposing \/ Writing \/ Reclaiming \/ Starting \/ Rest \/ Damage
                       \/ (Ripe /\ PowerLoss) \/ (Ripe /\ ProcessDeath)]_vars

\* Walks through many crashes: each comes while something is written, and what is
\* damaged is a block of the head that holds something.
HeadStruck == /\ found.joined # <<>>
              /\ LET h == Last(found.joined)
                 IN \E b \in Cells : page[h][b] # Zero /\ page'[h][b] # page[h][b]
StruckSpec == Init /\ [][\/ Proposing \/ Writing \/ Reclaiming \/ Starting \/ Rest
                         \/ (Damage /\ HeadStruck)
                         \/ (fly # {} /\ PowerLoss) \/ (fly # {} /\ ProcessDeath)]_vars

\* One shape is too large to search whole. Its batches come in one order, power is
\* lost once, when a freed file waits and no file is free, and the damage is to
\* the third file.
Plot == <<<<"freeing", 2>>, <<"single", 2>>, <<"carry", 1>>, <<"freeing", 2>>, <<"taken", 2>>,
          <<"taken", 2>>, <<"carry", 1>>>>
Plotted ==
    /\ Len(all') > Len(all) =>
         LET n == Len(all') - Begun o == all'[Len(all')]
         IN /\ n \in DOMAIN Plot /\ o.k = Plot[n][1]
            /\ o.g = Plot[n][2] \/ o.e[Plot[n][2]].i > 0
    /\ crashes' > crashes => dirty # <<>> /\ free = {}
    /\ damage' > damage => page'[3] # page[3]
PlottedSpec == Init /\ [][Next /\ Plotted]_vars

-----------------------------------------------------------------------------
(* States a check must reach to mean anything: each is claimed impossible,  *)
(* and the claim must fail.                                                 *)

NeverServesAfterTwoCrashes == ~(Running /\ crashes = 2 /\ answered > 0)
NeverServesDamaged == ~(Running /\ hurt /\ answered > 0)
NeverRefusesDamaged == ~(phase = "refused")
NeverServesPastALostFirstBlock ==
    ~(Served /\ \E f \in Range(found.joined) : page[f][0].k # "first")
NeverStartsFull == ~(Running /\ crashes > 0 /\ free = {} /\ dirty = <<>>)
NeverCrashesLate == ~(Down /\ Proposed > 12 /\ \E f \in Named(page) : page[f][0].id[1] > FileCount)
NeverUsedAgain == ~(Running /\ page[1][0].k = "first" /\ page[1][0].id[1] > 1)
NeverTorn == ~(Served /\ found.tail = "torn")
NeverServesFromCarry == ~(Served /\ \E g \in Groups : \E v \in Range(found.g[g].ids) :
    \A f \in Files, b \in Log : page[f][b].k = "record" => page[f][b].v # v)
NeverServesFromSnapshot == ~(Served /\ \E g \in Groups : found.g[g].first > 1)

=============================================================================
