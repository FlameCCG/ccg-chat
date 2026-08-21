package immodels

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/imcontract"
	"github.com/zeromicro/go-zero/core/stores/mon"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	maxMessageContentBytes = 16 << 10
	maxClientMessageID     = 64
)

var (
	ErrInvalidChatCommand    = errors.New("invalid chat command")
	ErrClientMessageConflict = errors.New("client message id payload conflict")
	ErrInvalidReadCursor     = errors.New("invalid read cursor")
	ErrReadCursorAhead       = errors.New("read cursor exceeds current sequence")
	ErrConversationAccess    = errors.New("conversation is inactive or unavailable")
)

type PersistMessageResult struct {
	ChatLog       *ChatLog
	EventID       string
	Duplicate     bool
	MemberVersion int64
}

type AdvanceReadResult struct {
	LastReadSeq int64
	Advanced    bool
	EventID     string
}

type ChatHistory struct {
	List          []*ChatLog
	CurrentSeq    int64
	NextBeforeSeq int64
	HasMore       bool
}

type ReadDetails struct {
	ReadCount       int64
	UnreadCount     int64
	ReadUserIDs     []string
	UnreadUserIDs   []string
	DetailAvailable bool
}

// MessageStore atomically assigns a sequence and persists the message,
// conversation state, and sender cursor.
type MessageStore interface {
	PersistMessage(ctx context.Context, command *imcontract.ChatCommand) (*PersistMessageResult, error)
	AdvanceReadCursor(ctx context.Context, command *imcontract.ReadCommand) (*AdvanceReadResult, error)
	ListHistory(ctx context.Context, conversationID string, beforeSeq, limit int64) (*ChatHistory, error)
	GetReadDetails(ctx context.Context, messageID string, detailLimit int64, detailMaxAge time.Duration) (*ReadDetails, error)
	GetMessage(ctx context.Context, messageID string) (*ChatLog, error)
	EnsureConversation(ctx context.Context, conversationID string, chatType constants.ChatType, memberVersion int64) (*Conversation, error)
	GetConversation(ctx context.Context, conversationID string) (*Conversation, error)
	ListConversations(ctx context.Context, conversationIDs []string) ([]*Conversation, error)
	EnsureIndexes(ctx context.Context) error
}

func (m *mongoMessageStore) GetMessage(ctx context.Context, messageID string) (*ChatLog, error) {
	objectID, err := primitive.ObjectIDFromHex(messageID)
	if err != nil {
		return nil, ErrInvalidObjectId
	}
	var message ChatLog
	if err := m.chatLogs.FindOne(ctx, bson.M{"_id": objectID}).Decode(&message); err != nil {
		return nil, err
	}
	return &message, nil
}

func (m *mongoMessageStore) EnsureConversation(ctx context.Context, conversationID string, chatType constants.ChatType, memberVersion int64) (*Conversation, error) {
	if conversationID == "" {
		return nil, ErrConversationAccess
	}
	now := time.Now().UTC()
	var conversation Conversation
	err := m.conversations.FindOneAndUpdate(ctx, bson.M{"conversationId": conversationID}, bson.M{
		"$setOnInsert": bson.M{
			"conversationId": conversationID, "chatType": chatType, "currentSeq": int64(0),
			"memberVersion": memberVersion, "createdAt": now,
		},
		"$set": bson.M{"updatedAt": now},
	}, options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)).Decode(&conversation)
	if err != nil {
		return nil, err
	}
	return &conversation, nil
}

func (m *mongoMessageStore) GetConversation(ctx context.Context, conversationID string) (*Conversation, error) {
	var conversation Conversation
	if err := m.conversations.FindOne(ctx, bson.M{"conversationId": conversationID}).Decode(&conversation); err != nil {
		return nil, err
	}
	return &conversation, nil
}

func (m *mongoMessageStore) ListConversations(ctx context.Context, conversationIDs []string) ([]*Conversation, error) {
	if len(conversationIDs) == 0 {
		return nil, nil
	}
	cursor, err := m.conversations.Find(ctx, bson.M{"conversationId": bson.M{"$in": conversationIDs}})
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	var conversations []*Conversation
	if err := cursor.All(ctx, &conversations); err != nil {
		return nil, err
	}
	return conversations, nil
}

type clientCacheEntry struct {
	log     *ChatLog
	expires time.Time
}

type clientDeduper struct {
	mu       sync.Mutex
	entries  map[string]clientCacheEntry
	capacity int
	ttl      time.Duration
}

func newClientDeduper(capacity int, ttl time.Duration) *clientDeduper {
	return &clientDeduper{
		entries:  make(map[string]clientCacheEntry),
		capacity: capacity,
		ttl:      ttl,
	}
}

func (d *clientDeduper) Load(key string) (*ChatLog, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	entry, ok := d.entries[key]
	if !ok {
		return nil, false
	}
	if time.Now().After(entry.expires) {
		delete(d.entries, key)
		return nil, false
	}
	return entry.log, true
}

func (d *clientDeduper) Store(key string, log *ChatLog) {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	if len(d.entries) >= d.capacity {
		for k, v := range d.entries {
			if now.After(v.expires) || len(d.entries) >= d.capacity {
				delete(d.entries, k)
			}
			if len(d.entries) < d.capacity {
				break
			}
		}
	}
	d.entries[key] = clientCacheEntry{log: log, expires: now.Add(d.ttl)}
}

type mongoMessageStore struct {
	model             *mon.Model
	conversations     *mongo.Collection
	chatLogs          *mongo.Collection
	userConversations *mongo.Collection
	recentClients     *clientDeduper
}

func NewMessageStore(url, db string) MessageStore {
	model := mon.MustNewModel(url, db, "conversation")
	database := model.Database()
	return &mongoMessageStore{
		model:             model,
		conversations:     database.Collection("conversation"),
		chatLogs:          database.Collection("chat_log"),
		userConversations: database.Collection(userConversationsCollection),
		recentClients:     newClientDeduper(100_000, 10*time.Minute),
	}
}

func MustMessageStore(url, db string) MessageStore {
	store := NewMessageStore(url, db)
	ctx, cancel := context.WithTimeout(context.Background(), ensureIndexTimeout)
	defer cancel()
	if err := store.EnsureIndexes(ctx); err != nil {
		panic(err)
	}
	return store
}

func (m *mongoMessageStore) PersistMessage(ctx context.Context, command *imcontract.ChatCommand) (*PersistMessageResult, error) {
	if err := validateChatCommand(command); err != nil {
		return nil, err
	}
	payloadHash := chatCommandPayloadHash(command)
	if command.SendTime == 0 {
		command.SendTime = time.Now().UnixNano()
	}

	started := time.Now()
	now := time.Now().UTC()
	cacheKey := command.SendID + ":" + command.ClientMsgID

	if stored, ok := m.recentClients.Load(cacheKey); ok {
		if stored.PayloadHash != payloadHash {
			return nil, ErrClientMessageConflict
		}
		mongoTransactionDuration.Observe(time.Since(started).Milliseconds(), "persist_message", "success")
		return &PersistMessageResult{
			ChatLog:       stored,
			EventID:       stored.ID.Hex(),
			Duplicate:     true,
			MemberVersion: command.MemberVersion,
		}, nil
	}

	conversation, err := m.nextConversationSequence(ctx, command, now)
	if err != nil {
		mongoTransactionDuration.Observe(time.Since(started).Milliseconds(), "persist_message", "error")
		return nil, fmt.Errorf("allocating conversation sequence: %w", err)
	}

	chatLog := newChatLog(command, conversation.CurrentSeq, payloadHash, now)
	if _, err := m.chatLogs.InsertOne(ctx, chatLog); err != nil {
		if mongo.IsDuplicateKeyError(err) {
			stored, findErr := m.findByClientMessageID(ctx, command.SendID, command.ClientMsgID)
			if findErr == nil {
				m.recentClients.Store(cacheKey, stored)
				if stored.PayloadHash != payloadHash {
					return nil, ErrClientMessageConflict
				}
				mongoTransactionDuration.Observe(time.Since(started).Milliseconds(), "persist_message", "success")
				return &PersistMessageResult{
					ChatLog:       stored,
					EventID:       stored.ID.Hex(),
					Duplicate:     true,
					MemberVersion: conversation.MemberVersion,
				}, nil
			}
		}
		mongoTransactionDuration.Observe(time.Since(started).Milliseconds(), "persist_message", "error")
		return nil, fmt.Errorf("inserting chat log: %w", err)
	}

	m.recentClients.Store(cacheKey, chatLog)
	_ = m.advanceSenderCursor(ctx, command, conversation.CurrentSeq, now)
	_ = m.updateConversationLatestMessage(ctx, command.ConversationID, chatLog, now)

	mongoTransactionDuration.Observe(time.Since(started).Milliseconds(), "persist_message", "success")
	return &PersistMessageResult{
		ChatLog:       chatLog,
		EventID:       chatLog.ID.Hex(),
		Duplicate:     false,
		MemberVersion: conversation.MemberVersion,
	}, nil
}

func (m *mongoMessageStore) findByClientMessageID(ctx context.Context, sendID, clientMessageID string) (*ChatLog, error) {
	var stored ChatLog
	err := m.chatLogs.FindOne(ctx, bson.M{"sendId": sendID, "clientMsgId": clientMessageID}).Decode(&stored)
	return &stored, err
}

func (m *mongoMessageStore) AdvanceReadCursor(ctx context.Context, command *imcontract.ReadCommand) (*AdvanceReadResult, error) {
	if command == nil || command.ConversationID == "" || command.UserID == "" || command.LastReadSeq <= 0 {
		return nil, ErrInvalidReadCursor
	}

	started := time.Now()
	var conversation Conversation
	if err := m.conversations.FindOne(ctx, bson.M{"conversationId": command.ConversationID}).Decode(&conversation); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			mongoTransactionDuration.Observe(time.Since(started).Milliseconds(), "advance_read", "error")
			return nil, ErrConversationAccess
		}
		mongoTransactionDuration.Observe(time.Since(started).Milliseconds(), "advance_read", "error")
		return nil, fmt.Errorf("loading conversation sequence: %w", err)
	}
	if command.LastReadSeq > conversation.CurrentSeq {
		mongoTransactionDuration.Observe(time.Since(started).Milliseconds(), "advance_read", "error")
		return nil, ErrReadCursorAhead
	}

	filter := bson.M{
		"userId": command.UserID, "conversationId": command.ConversationID, "active": true,
		"$or": []bson.M{{"lastReadSeq": bson.M{"$lt": command.LastReadSeq}}, {"lastReadSeq": bson.M{"$exists": false}}},
	}
	now := time.Now().UTC()
	var cursor UserConversation
	err := m.userConversations.FindOneAndUpdate(ctx, filter,
		bson.M{"$max": bson.M{"lastReadSeq": command.LastReadSeq}, "$set": bson.M{"updatedAt": now}},
		options.FindOneAndUpdate().SetReturnDocument(options.After),
	).Decode(&cursor)
	if errors.Is(err, mongo.ErrNoDocuments) {
		var existing UserConversation
		if findErr := m.userConversations.FindOne(ctx, bson.M{
			"userId": command.UserID, "conversationId": command.ConversationID, "active": true,
		}).Decode(&existing); findErr != nil {
			if errors.Is(findErr, mongo.ErrNoDocuments) {
				mongoTransactionDuration.Observe(time.Since(started).Milliseconds(), "advance_read", "error")
				return nil, ErrConversationAccess
			}
			mongoTransactionDuration.Observe(time.Since(started).Milliseconds(), "advance_read", "error")
			return nil, fmt.Errorf("loading existing read cursor: %w", findErr)
		}
		mongoTransactionDuration.Observe(time.Since(started).Milliseconds(), "advance_read", "success")
		return &AdvanceReadResult{LastReadSeq: existing.LastReadSeq}, nil
	}
	if err != nil {
		mongoTransactionDuration.Observe(time.Since(started).Milliseconds(), "advance_read", "error")
		return nil, fmt.Errorf("advancing read cursor: %w", err)
	}

	mongoTransactionDuration.Observe(time.Since(started).Milliseconds(), "advance_read", "success")
	return &AdvanceReadResult{
		Advanced:    true,
		LastReadSeq: cursor.LastReadSeq,
		EventID:     fmt.Sprintf("read:%s:%s:%d", command.ConversationID, command.UserID, cursor.LastReadSeq),
	}, nil
}

func (m *mongoMessageStore) ListHistory(ctx context.Context, conversationID string, beforeSeq, limit int64) (*ChatHistory, error) {
	if conversationID == "" {
		return nil, ErrConversationAccess
	}
	if limit <= 0 || limit > DefaultChatLogLimit {
		limit = DefaultChatLogLimit
	}
	var conversation Conversation
	if err := m.conversations.FindOne(ctx, bson.M{"conversationId": conversationID}).Decode(&conversation); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, ErrConversationAccess
		}
		return nil, err
	}
	if beforeSeq <= 0 || beforeSeq > conversation.CurrentSeq+1 {
		beforeSeq = conversation.CurrentSeq + 1
	}

	cursor, err := m.chatLogs.Find(ctx,
		bson.M{"conversationId": conversationID, "seq": bson.M{"$lt": beforeSeq}},
		options.Find().SetSort(bson.D{{Key: "seq", Value: -1}}).SetLimit(limit+1),
	)
	if err != nil {
		return nil, fmt.Errorf("querying chat history: %w", err)
	}
	defer cursor.Close(ctx)
	var logs []*ChatLog
	if err := cursor.All(ctx, &logs); err != nil {
		return nil, fmt.Errorf("decoding chat history: %w", err)
	}
	history := &ChatHistory{List: logs, CurrentSeq: conversation.CurrentSeq}
	if int64(len(logs)) > limit {
		history.HasMore = true
		history.List = logs[:limit]
	}
	if len(history.List) > 0 {
		history.NextBeforeSeq = history.List[len(history.List)-1].Seq
	}
	return history, nil
}

func (m *mongoMessageStore) GetReadDetails(ctx context.Context, messageID string, detailLimit int64, detailMaxAge time.Duration) (*ReadDetails, error) {
	objectID, err := primitive.ObjectIDFromHex(messageID)
	if err != nil {
		return nil, ErrInvalidObjectId
	}
	var chatLog ChatLog
	if err := m.chatLogs.FindOne(ctx, bson.M{"_id": objectID}).Decode(&chatLog); err != nil {
		return nil, err
	}
	baseFilter := bson.M{
		"conversationId": chatLog.ConversationId,
		"active":         true,
		"joinedSeq":      bson.M{"$lte": chatLog.Seq},
		"userId":         bson.M{"$ne": chatLog.SendId},
	}
	validCount, err := m.userConversations.CountDocuments(ctx, baseFilter)
	if err != nil {
		return nil, fmt.Errorf("counting message members: %w", err)
	}
	readFilter := cloneBSONMap(baseFilter)
	readFilter["lastReadSeq"] = bson.M{"$gte": chatLog.Seq}
	readCount, err := m.userConversations.CountDocuments(ctx, readFilter)
	if err != nil {
		return nil, fmt.Errorf("counting message readers: %w", err)
	}
	details := &ReadDetails{ReadCount: readCount, UnreadCount: validCount - readCount}
	if detailLimit <= 0 || validCount > detailLimit || detailMaxAge <= 0 || time.Since(chatLog.CreateAt) > detailMaxAge {
		return details, nil
	}
	details.DetailAvailable = true
	if details.ReadUserIDs, err = m.listCursorUserIDs(ctx, readFilter); err != nil {
		return nil, err
	}
	unreadFilter := cloneBSONMap(baseFilter)
	unreadFilter["$or"] = []bson.M{{"lastReadSeq": bson.M{"$lt": chatLog.Seq}}, {"lastReadSeq": bson.M{"$exists": false}}}
	if details.UnreadUserIDs, err = m.listCursorUserIDs(ctx, unreadFilter); err != nil {
		return nil, err
	}
	return details, nil
}

func (m *mongoMessageStore) listCursorUserIDs(ctx context.Context, filter bson.M) ([]string, error) {
	cursor, err := m.userConversations.Find(ctx, filter, options.Find().SetProjection(bson.M{"userId": 1, "_id": 0}))
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	var rows []struct {
		UserID string `bson:"userId"`
	}
	if err := cursor.All(ctx, &rows); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.UserID)
	}
	return ids, nil
}

func cloneBSONMap(source bson.M) bson.M {
	clone := make(bson.M, len(source))
	for key, value := range source {
		clone[key] = value
	}
	return clone
}

func (m *mongoMessageStore) nextConversationSequence(ctx context.Context, command *imcontract.ChatCommand, now time.Time) (*Conversation, error) {
	filter := bson.M{"conversationId": command.ConversationID}
	update := bson.M{
		"$setOnInsert": bson.M{
			"conversationId": command.ConversationID,
			"chatType":       command.ChatType,
			"createdAt":      now,
		},
		"$inc": bson.M{"currentSeq": 1},
		"$set": bson.M{"updatedAt": now, "memberVersion": command.MemberVersion},
	}
	var conversation Conversation
	err := m.conversations.FindOneAndUpdate(ctx, filter, update,
		options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After),
	).Decode(&conversation)
	if err != nil {
		return nil, fmt.Errorf("allocating conversation sequence: %w", err)
	}
	return &conversation, nil
}

func (m *mongoMessageStore) advanceSenderCursor(ctx context.Context, command *imcontract.ChatCommand, sequence int64, now time.Time) error {
	filter := bson.M{"userId": command.SendID, "conversationId": command.ConversationID}
	update := bson.M{
		"$setOnInsert": bson.M{
			"userId":         command.SendID,
			"conversationId": command.ConversationID,
			"chatType":       command.ChatType,
			"joinedSeq":      sequence,
			"createdAt":      now,
		},
		"$set": bson.M{"active": true, "isShow": true, "updatedAt": now},
		"$max": bson.M{"lastReadSeq": sequence},
	}
	if _, err := m.userConversations.UpdateOne(ctx, filter, update, options.Update().SetUpsert(true)); err != nil {
		return fmt.Errorf("advancing sender read cursor: %w", err)
	}
	return nil
}

func (m *mongoMessageStore) updateConversationLatestMessage(ctx context.Context, conversationID string, chatLog *ChatLog, now time.Time) error {
	filter := bson.M{"conversationId": conversationID}
	update := bson.M{
		"$set": bson.M{
			"latestMessage": chatLog,
			"updatedAt":     now,
		},
	}
	_, err := m.conversations.UpdateOne(ctx, filter, update)
	return err
}

func (m *mongoMessageStore) EnsureIndexes(ctx context.Context) error {
	indexSets := []struct {
		collection *mongo.Collection
		indexes    []mongo.IndexModel
	}{
		{m.conversations, conversationIndexes()},
		{m.chatLogs, chatLogIndexes()},
		{m.userConversations, userConversationIndexes()},
	}
	for _, set := range indexSets {
		if _, err := set.collection.Indexes().CreateMany(ctx, set.indexes); err != nil {
			return fmt.Errorf("creating indexes for %s: %w", set.collection.Name(), err)
		}
	}
	return nil
}

func validateChatCommand(command *imcontract.ChatCommand) error {
	if command == nil || strings.TrimSpace(command.ConversationID) == "" || strings.TrimSpace(command.SendID) == "" ||
		strings.TrimSpace(command.ClientMsgID) == "" || len(command.ClientMsgID) > maxClientMessageID || len(command.Content) > maxMessageContentBytes {
		return ErrInvalidChatCommand
	}
	return nil
}

func chatCommandPayloadHash(command *imcontract.ChatCommand) string {
	hash := sha256.New()
	_, _ = fmt.Fprintf(hash, "%s\x00%d\x00%s\x00%s\x00%d\x00%s", command.ConversationID, command.ChatType,
		command.SendID, command.RecvID, command.MessageType, command.Content)
	return hex.EncodeToString(hash.Sum(nil))
}

func newChatLog(command *imcontract.ChatCommand, sequence int64, payloadHash string, now time.Time) *ChatLog {
	return &ChatLog{
		ID:             primitive.NewObjectID(),
		ConversationId: command.ConversationID,
		SendId:         command.SendID,
		RecvId:         command.RecvID,
		MsgType:        command.MessageType,
		ChatType:       command.ChatType,
		Seq:            sequence,
		PayloadHash:    payloadHash,
		MsgContent:     command.Content,
		SendTime:       command.SendTime,
		ClientMsgId:    command.ClientMsgID,
		CreateAt:       now,
		UpdateAt:       now,
	}
}

func conversationIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{{
		Keys:    bson.D{{Key: "conversationId", Value: 1}},
		Options: options.Index().SetName("uniq_conversation_id").SetUnique(true),
	}}
}

func chatLogIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "conversationId", Value: 1}, {Key: "seq", Value: 1}}, Options: options.Index().SetName("uniq_conversation_seq").SetUnique(true)},
		{Keys: bson.D{{Key: "sendId", Value: 1}, {Key: "clientMsgId", Value: 1}}, Options: options.Index().SetName("uniq_sender_client_msg").SetUnique(true)},
		{Keys: bson.D{{Key: "conversationId", Value: 1}, {Key: "seq", Value: -1}}, Options: options.Index().SetName("conversation_seq_desc")},
	}
}

func userConversationIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		userConversationIndex(),
		{Keys: bson.D{{Key: "conversationId", Value: 1}, {Key: "active", Value: 1}, {Key: "joinedSeq", Value: 1}, {Key: "lastReadSeq", Value: 1}}, Options: options.Index().SetName("conversation_read_cursors")},
	}
}
