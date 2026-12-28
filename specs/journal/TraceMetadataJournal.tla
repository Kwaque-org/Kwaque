------------------------ MODULE TraceMetadataJournal ------------------------
(***************************************************************************)
(* A run of the journal's code is a behaviour of the model. The run is a   *)
(* sequence of steps, `Lines` of the module JournalTrace: what the code's  *)
(* callers were told, and what was asked of its device, read back from the *)
(* bytes of every write. A step of the run is taken only by the action of  *)
(* the model that it names, with the values it tells; a value that it      *)
(* leaves out is the model's to choose, and so are the few steps that      *)
(* leave no trace on the device. The run is one of the model's when some   *)
(* behaviour takes every step of it: NotTaken is then violated. On the way *)
(* no state may break what the model's other checks hold every state to.   *)
(*                                                                         *)
(* A run writes one record a block, as the model does.                     *)
(***************************************************************************)
EXTENDS MCMetadataJournal, JournalTrace

VARIABLE next   \* the step of the run that is to be taken

Line == Lines[next]
Is(what) == next <= Len(Lines) /\ Line.is = what
\* Whether the step tells no other value.
Tells(name, value) == name \in DOMAIN Line => Line[name] = value

\* The write that an action issues, and whether it is the one of the step.
Issued(tag) ==
    \E w \in fly' \ fly : /\ w.tag = tag /\ Tells("f", w.f) /\ Tells("b", w.b)
                         /\ Tells("v", [j \in DOMAIN w.c |-> w.c[j].v])
                         /\ Tells("s", w.c[1].s)
IssuedFirst ==
    \E w \in fly' \ fly :
        /\ w.tag = "first" /\ Tells("f", w.f)
        /\ LET x == w.c[1]
           IN /\ Tells("q", x.id[1]) /\ Tells("end", x.end) /\ Tells("no", x.no)
              /\ Tells("m", [g \in Groups |-> <<x.m[g].first, x.m[g].base, x.m[g].last,
                                                x.m[g].tip, x.m[g].term>>])
IssuedFooter ==
    \E w \in fly' \ fly : /\ w.tag = "footer" /\ Tells("f", w.f) /\ Tells("b", w.b)
                         /\ Tells("no", w.c[1].no) /\ Tells("end", w.c[1].end)
Ended == \E w \in fly \ fly' : w.tag = Line.w /\ Tells("f", w.f) /\ Tells("b", w.b)

\* Entries, one for each group of the batch: what they go on from is not told
\* but follows from where they go.
Accepted ==
    /\ Is("accept")
    /\ LET S == {x.g : x \in Range(Line.e)}
           Of_(g) == CHOOSE x \in Range(Line.e) : x.g = g
           Before(g) == LET s == Now(g) i == Of_(g).i
                        IN IF i = s.first THEN s.base ELSE s.ids[i - s.first]
       IN /\ \A g \in S : LET s == Now(g) i == Of_(g).i
                          IN /\ i \in s.first..(LastIndex(s) + 1)
                             /\ Line.k # "overwrite" => i = LastIndex(s) + 1
                             /\ Of_(g).t >= s.term
          /\ Offer(Line.k, S, [g \in S |-> [i |-> Of_(g).i, t |-> Of_(g).t, p |-> Before(g)]])
\* A snapshot of entries that are answered and that nothing accepted replaces.
Marked ==
    /\ Is("taken") /\ Running
    /\ LET g == Line.g s == Now(g) n == Line.at - s.first + 1
       IN /\ n \in 1..Settled(g)
          /\ Accept(Own("taken", g, Line.at, s.ids[n], <<>>))
    /\ UNCHANGED <<files, set, phase, found, owners, bounds>>
\* A group's log is read, while the journal needs its oldest file back and that
\* log is what holds it; then it is written once more, or the group went on and it
\* is not.
Carried == \/ Is("reads") /\ ReadCarry(Line.g)
           \/ Is("carry") /\ AppendCarry(Line.g) /\ Len(all') = Len(all) + 1
           \/ Is("dropped") /\ AppendCarry(Line.g) /\ UNCHANGED all
Answered == /\ Is("answered") /\ Running /\ UNCHANGED vars
            /\ \E j \in 1..answered : cur[j] = Line.v

\* A seal beside a file's first batches goes out as the first write of that file
\* ends: the step says that it did, and is no other.
Sealing == /\ Is("sealing") /\ Running /\ UNCHANGED vars
           /\ \E w \in fly : w.tag = "seal" /\ w.f = Line.f /\ w.b = Line.b

Asked == \/ Is("cohort") /\ IssueCohort /\ Issued("cohort")
         \/ Is("first") /\ (\E f \in free : Begin(f)) /\ IssuedFirst
         \/ Is("zeros") /\ IssueZeros /\ Issued(Line.w)
         \/ Is("footer") /\ (IssueFooter \/ IssueStartFooter) /\ IssuedFooter
         \/ Is("seal") /\ IssueStartSeal /\ Issued("seal")
Done ==
    /\ Is("ended")
    /\ CASE Line.w = "cohort" -> CohortDone
       []   Line.w = "first" -> FirstDone
       []   Line.w = "seal" -> SealDone \/ StartSealDone
       []   Line.w = "footer" -> FooterDone \/ StartFooterDone
       []   OTHER -> ZerosDone
    /\ Ended

\* What the power left of each block that was not durable: the blocks that are told
\* are among those, and one that is not told is as it was.
Fate(c) == LET told == {x \in Range(Line.fates) : x.f = c[1] /\ x.b = c[2]}
           IN IF told = {} THEN "lost" ELSE (CHOOSE x \in told : TRUE).as
Ends == \/ /\ Is("power")
           /\ \A x \in Range(Line.fates) : <<x.f, x.b>> \in Unlike(Target, disk)
           /\ LosePower([c \in Unlike(Target, disk) |-> Fate(c)])
        \/ Is("dies") /\ Line.given \subseteq Unlike(Target, page) /\ Die(Line.given)
        \/ Is("stop") /\ Die({})
        \/ Is("damage") /\ Strike(Line.f, Line.b, Bad)

Starts == \/ /\ Is("read") /\ Tells("refused", found.refused)
             /\ IF found.refused THEN Refuse
                ELSE /\ Tells("tail", found.tail) /\ Tells("end", found.end)
                     /\ Tells("q", [j \in DOMAIN found.joined |-> Sequence(page, found.joined[j])])
                     /\ Read
          \/ /\ Is("flush") /\ StartFlush /\ Tells("f", Last(run))
             /\ Tells("clean", \A b \in pos..(End - 1) : disk'[Last(run)][b] = Zero)
          \/ Is("flush") /\ StartFlushOld /\ Len(run) >= 2 /\ Tells("f", Previous)
          \/ /\ Is("serve") /\ Serve /\ Tells("no", life)
             /\ Tells("g", [g \in Groups |-> LET s == At(durable, g)
                                            IN <<s.first, s.base, LastIndex(s), Tip(s)>>])

\* A file given back, which shows once it is written over, and the parts of a
\* start that have nothing to do or whose writes the flush behind them tells.
Silent == \/ FreeOldest
          \/ StartZeros
          \/ Step("seal") /\ IssueStartSeal /\ UNCHANGED fly
          \/ StartFlushOld /\ Len(run) < 2

\* Told as it goes, so that a run that is not the model's names the step.
ASSUME TLCSet(1, 0)
Taken_ == /\ next' = next + 1
          /\ IF next > TLCGet(1) THEN TLCSet(1, next) /\ PrintT(<<"taken", next>>) ELSE TRUE
TraceInit == Init /\ next = 1
TraceNext == \/ (Accepted \/ Marked \/ Carried \/ Answered \/ Sealing \/ Asked \/ Done \/ Ends \/ Starts) /\ Taken_
             \/ next <= Len(Lines) /\ Silent /\ UNCHANGED next
TraceSpec == TraceInit /\ [][TraceNext]_<<vars, next>>
NotTaken == next <= Len(Lines)

\* What every state on the way is held to, beside the invariants of the model's
\* own checks. The one of indexes and terms is asked of each batch as it comes:
\* all pairs of a run's are too many.
NewestUnique ==
    all # <<>> => \A v \in 1..(Len(all) - 1), g \in Groups :
        LET a == all[v].e[g] b == Last(all).e[g]
        IN a.i > 0 => ~(a.i = b.i /\ a.t = b.t)

=============================================================================
