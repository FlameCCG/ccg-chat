db = db.getSiblingDB("admin");

try {
  rs.status();
} catch (error) {
  rs.initiate({ _id: "rs0", members: [{ _id: 0, host: "mongo:27017" }] });
}

for (let attempt = 0; attempt < 60; attempt++) {
  try {
    if (db.hello().isWritablePrimary) break;
  } catch (error) {}
  sleep(1000);
}

db = db.getSiblingDB("ccg-chat");
db.chat_log.createIndex(
  { conversationId: 1, seq: 1 },
  { name: "uniq_conversation_seq", unique: true },
);
db.chat_log.createIndex(
  { sendId: 1, clientMsgId: 1 },
  { name: "uniq_sender_client_msg", unique: true },
);
db.chat_log.createIndex(
  { conversationId: 1, seq: -1 },
  { name: "conversation_seq_desc" },
);
db.conversation.createIndex(
  { conversationId: 1 },
  { name: "uniq_conversation_id", unique: true },
);
db.user_conversations.createIndex(
  { userId: 1, conversationId: 1 },
  { name: "uniq_user_conversation", unique: true },
);
db.user_conversations.createIndex(
  { conversationId: 1, active: 1, joinedSeq: 1, lastReadSeq: 1 },
  { name: "conversation_read_cursors" },
);
