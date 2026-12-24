package raft

//
// This is an outline of the API that raft must expose to
// the service (or tester). See comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   Create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   Start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   Each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester) in the same server.
//

import (
	"cs351/labrpc"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// As each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). Set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
}

type LogEntry struct {
	Term    int
	Command interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu    sync.Mutex          // Lock to protect shared access to this peer's state
	peers []*labrpc.ClientEnd // RPC end points of all peers
	me    int                 // This peer's index into peers[]
	dead  int32               // Set by Kill()

	// Your data here (3A, 3B).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	currentTerm      int
	votedFor         int
	state            string
	electionDeadline time.Time
	lastHeartbeat    time.Time
	log              []LogEntry
	commitIndex      int
	lastApplied      int
	applyCh          chan ApplyMsg
	nextIndex        []int
	matchIndex       []int
	// END OF MY CODE
}

// Return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	var term int
	var isleader bool
	// Your code here (3A).
	rf.mu.Lock()
	term = rf.currentTerm
	isleader = (rf.state == "leader" && !rf.killed())
	rf.mu.Unlock()
	// END OF MY CODE

	return term, isleader
}

// Example RequestVote RPC arguments structure.
// Field names must start with capital letters!
type RequestVoteArgs struct {
	// START OF MY CODE
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
	// END OF MY CODE
}

// Example RequestVote RPC reply structure.
// Field names must start with capital letters!
type RequestVoteReply struct {
	// START OF MY CODE
	Term        int
	VoteGranted bool
	// END OF MY CODE
}

// START OF MY CODE
type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}
type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictTerm  int
	ConflictIndex int
}

// END OF MY CODE

// Example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if rf.killed() || args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.state = "follower"
		rf.electionDeadline = time.Now().Add(time.Duration(400+rand.Intn(350)) * time.Millisecond)
	}

	reply.Term = rf.currentTerm
	myLastIndex := len(rf.log) - 1
	myLastTerm := rf.log[myLastIndex].Term
	upToDate := args.LastLogTerm > myLastTerm || (args.LastLogTerm == myLastTerm && args.LastLogIndex >= myLastIndex)
	if upToDate && (rf.votedFor == -1 || rf.votedFor == args.CandidateID) {
		rf.votedFor = args.CandidateID
		reply.VoteGranted = true
		rf.electionDeadline = time.Now().Add(time.Duration(400+rand.Intn(350)) * time.Millisecond)
	}
	// END OF MY CODE
}

// START OF MY CODE
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Term = rf.currentTerm
	reply.Success = false
	reply.ConflictTerm = -1
	reply.ConflictIndex = len(rf.log)

	if rf.killed() || args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}

	rf.state = "follower"
	rf.electionDeadline = time.Now().Add(time.Duration(400+rand.Intn(350)) * time.Millisecond)
	reply.Term = rf.currentTerm

	if args.PrevLogIndex < 0 || args.PrevLogIndex >= len(rf.log) {
		return
	}
	if rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		reply.ConflictTerm = rf.log[args.PrevLogIndex].Term
		pos := args.PrevLogIndex
		for pos > 0 && rf.log[pos-1].Term == reply.ConflictTerm {
			pos--
		}
		reply.ConflictIndex = pos
		return
	}

	for i, entry := range args.Entries {
		index := args.PrevLogIndex + 1 + i
		if index < len(rf.log) {
			if rf.log[index].Term != entry.Term {
				rf.log = append(rf.log[:index], args.Entries[i:]...)
				break
			}
		} else {
			rf.log = append(rf.log, args.Entries[i:]...)
			break
		}
	}

	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = args.LeaderCommit
		if rf.commitIndex > len(rf.log)-1 {
			rf.commitIndex = len(rf.log) - 1
		}
	}
	reply.Success = true
}

func (rf *Raft) sendHeartbeats(term int) {
	rf.mu.Lock()
	if rf.killed() || rf.state != "leader" || rf.currentTerm != term {
		rf.mu.Unlock()
		return
	}

	for s := range rf.peers {
		if s == rf.me {
			continue
		}
		next := rf.nextIndex[s]
		if next < 1 {
			next = 1
		}
		if next > len(rf.log) {
			next = len(rf.log)
		}
		args := AppendEntriesArgs{
			Term:         term,
			LeaderID:     rf.me,
			PrevLogIndex: next - 1,
			PrevLogTerm:  rf.log[next-1].Term,
			Entries:      append([]LogEntry(nil), rf.log[next:]...),
			LeaderCommit: rf.commitIndex,
		}
		go func(s int, args AppendEntriesArgs) {
			var reply AppendEntriesReply
			if !rf.sendAppendEntries(s, &args, &reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.killed() {
				return
			}

			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.votedFor = -1
				rf.state = "follower"
				rf.electionDeadline = time.Now().Add(time.Duration(400+rand.Intn(350)) * time.Millisecond)
				return
			}
			if rf.state != "leader" || rf.currentTerm != term {
				return
			}

			if reply.Success {
				matched := args.PrevLogIndex + len(args.Entries)
				if matched > rf.matchIndex[s] {
					rf.matchIndex[s] = matched
				}
				if matched+1 > rf.nextIndex[s] {
					rf.nextIndex[s] = matched + 1
				}
				rf.updateCommitLocked()
			} else {
				next := reply.ConflictIndex
				if reply.ConflictTerm != -1 {
					found := -1
					for i := len(rf.log) - 1; i >= 1; i-- {
						if rf.log[i].Term == reply.ConflictTerm {
							found = i
							break
						}
					}
					if found >= 0 {
						next = found + 1
					}
				}
				if next < 1 {
					next = 1
				}
				if next >= rf.nextIndex[s] {
					next = rf.nextIndex[s] - 1
				}
				if next < 1 {
					next = 1
				}
				rf.nextIndex[s] = next
			}
		}(s, args)
	}
	rf.mu.Unlock()
}

func (rf *Raft) becomeLeaderLocked() {
	rf.state = "leader"
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))
	for i := range rf.peers {
		rf.nextIndex[i] = len(rf.log)
	}
	rf.matchIndex[rf.me] = len(rf.log) - 1
	rf.lastHeartbeat = time.Time{}
}

func (rf *Raft) updateCommitLocked() {
	for n := len(rf.log) - 1; n > rf.commitIndex; n-- {
		if rf.log[n].Term != rf.currentTerm {
			continue
		}
		count := 1
		for i := range rf.peers {
			if i != rf.me && rf.matchIndex[i] >= n {
				count++
			}
		}
		if count > len(rf.peers)/2 {
			rf.commitIndex = n
			return
		}
	}
}

// END OF MY CODE

// Example code to send a RequestVote RPC to a server.
// Server is the index of the target server in rf.peers[].
// Expects RPC arguments in args. Fills in *reply with RPC reply,
// so caller should pass &reply.
//
// The types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// Look at the comments in ../labrpc/labrpc.go for more details.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

// START OF MY CODE
func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	return rf.peers[server].Call("Raft.AppendEntries", args, reply)
}

// END OF MY CODE

// The service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. If this
// server isn't the leader, returns false. Otherwise start the
// agreement and return immediately. There is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. Even if the Raft instance has been killed,
// this function should return gracefully.
//
// The first return value is the index that the command will appear at
// if it's ever committed. The second return value is the current
// term. The third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.killed() || rf.state != "leader" {
		return -1, rf.currentTerm, false
	}
	index := len(rf.log)
	term := rf.currentTerm
	rf.log = append(rf.log, LogEntry{Term: term, Command: command})
	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = len(rf.log)
	rf.updateCommitLocked()
	return index, term, true
}

// The tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. Your code can use killed() to
// check whether Kill() has been called. The use of atomic avoids the
// need for a lock.
//
// The issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. Any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

// The ticker go routine starts a new election if this peer hasn't received
// heartsbeats recently.
func (rf *Raft) ticker() {
	for rf.killed() == false {
		// Your code here to check if a leader election should
		// be started and to randomize sleeping time using
		// time.Sleep().
		rf.mu.Lock()

		if rf.state != "leader" && time.Now().After(rf.electionDeadline) {
			rf.state = "candidate"
			rf.currentTerm++
			term := rf.currentTerm
			rf.votedFor = rf.me
			votes := 1

			rf.electionDeadline = time.Now().Add(time.Duration(400+rand.Intn(350)) * time.Millisecond)
			if votes > len(rf.peers)/2 {
				rf.becomeLeaderLocked()
			}

			args := RequestVoteArgs{
				Term:         term,
				CandidateID:  rf.me,
				LastLogIndex: len(rf.log) - 1,
				LastLogTerm:  rf.log[len(rf.log)-1].Term,
			}
			rf.mu.Unlock()

			for s := range rf.peers {
				if s != rf.me {
					go func(s int) {
						var reply RequestVoteReply
						if !rf.sendRequestVote(s, &args, &reply) || rf.killed() {
							return
						}
						rf.mu.Lock()
						defer rf.mu.Unlock()

						if reply.Term > rf.currentTerm {
							rf.currentTerm = reply.Term
							rf.votedFor = -1
							rf.state = "follower"
							rf.electionDeadline = time.Now().Add(time.Duration(400+rand.Intn(350)) * time.Millisecond)
							return
						}
						if rf.currentTerm != term || rf.state != "candidate" {
							return
						}
						if reply.VoteGranted && reply.Term == term {
							votes++
							if votes > len(rf.peers)/2 {
								rf.becomeLeaderLocked()
							}
						}
					}(s)
				}
			}
		} else {
			term := rf.currentTerm
			sendNow := rf.state == "leader" && time.Since(rf.lastHeartbeat) >= 120*time.Millisecond
			if sendNow {
				rf.lastHeartbeat = time.Now()
			}
			rf.mu.Unlock()
			if sendNow {
				rf.sendHeartbeats(term)
			}
		}
		time.Sleep(20 * time.Millisecond)
		// END OF MY CODE
	}
}

func (rf *Raft) applier() {
	for !rf.killed() {
		rf.mu.Lock()
		if rf.lastApplied < rf.commitIndex {
			rf.lastApplied++
			index := rf.lastApplied
			msg := ApplyMsg{CommandValid: true, Command: rf.log[index].Command, CommandIndex: index}
			rf.mu.Unlock()
			rf.applyCh <- msg
		} else {
			rf.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// The service or tester wants to create a Raft server. The ports
// of all the Raft servers (including this one) are in peers[]. This
// server's port is peers[me]. All the servers' peers[] arrays
// have the same order. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.me = me

	// Your initialization code here (3A, 3B).
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.state = "follower"
	rf.electionDeadline = time.Now().Add(time.Duration(400+rand.Intn(350)) * time.Millisecond)
	// END OF MY CODE

	rf.log = []LogEntry{{Term: 0}}
	rf.applyCh = applyCh
	go rf.ticker()
	go rf.applier()

	return rf
}
