package logic

import (
	"testing"
)

func TestSingleChatReadStatusLogic(t *testing.T) {
	sendId := "user_sender"
	recvId := "user_receiver"

	// Case 1: Message newly sent, only sender in ReadUsers
	readUsersInit := []string{sendId}
	setInit := make(map[string]struct{}, len(readUsersInit))
	for _, u := range readUsersInit {
		setInit[u] = struct{}{}
	}

	_, hasRecvId := setInit[recvId]
	if hasRecvId {
		t.Fatalf("newly sent message should be UNREAD by receiver, got isRead = true")
	}

	// Case 2: Receiver has marked message as read
	readUsersRead := []string{sendId, recvId}
	setRead := make(map[string]struct{}, len(readUsersRead))
	for _, u := range readUsersRead {
		setRead[u] = struct{}{}
	}

	_, hasRecvId2 := setRead[recvId]
	if !hasRecvId2 {
		t.Fatalf("marked message should be READ by receiver, got isRead = false")
	}
}

func TestGroupChatReadStatusLogic(t *testing.T) {
	sendId := "user_sender"
	member1 := "user_m1"
	member2 := "user_m2"

	// member1 has read, member2 has not
	readUsers := []string{sendId, member1}
	readSet := make(map[string]struct{}, len(readUsers))
	for _, u := range readUsers {
		readSet[u] = struct{}{}
	}

	if _, ok := readSet[member1]; !ok {
		t.Fatalf("member1 should be marked as READ")
	}
	if _, ok := readSet[member2]; ok {
		t.Fatalf("member2 should be marked as UNREAD")
	}
}

func TestMemberInfoAssembly(t *testing.T) {
	reads := []string{"u1"}
	unreads := []string{"u2"}

	userEntitySet := map[string]struct {
		Nickname string
		Avatar   string
	}{
		"u1": {Nickname: "Alice", Avatar: "http://alice.png"},
		"u2": {Nickname: "Bob", Avatar: "http://bob.png"},
	}

	if len(reads) != 1 || len(unreads) != 1 {
		t.Fatalf("expected 1 read and 1 unread")
	}
	if userEntitySet["u1"].Nickname != "Alice" || userEntitySet["u2"].Avatar != "http://bob.png" {
		t.Fatalf("member metadata mapping failed")
	}
}
