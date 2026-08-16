// CCG Chat Mongo indexes. Executed by the official mongo image only on the
// first start of an empty data volume. Existing deployments should run these
// statements manually/migrated.
db = db.getSiblingDB('easy-chat');

db.chat_log.createIndex({conversationId: 1, sendTime: -1}, {name: 'idx_conversation_sendtime'});
db.chat_log.createIndex(
  {sendId: 1, clientMsgId: 1},
  {name: 'uniq_sender_clientmsgid', unique: true, partialFilterExpression: {clientMsgId: {$type: 'string'}}}
);
db.conversation.createIndex({conversationId: 1}, {name: 'uniq_conversation_id', unique: true});
db.user_conversations.createIndex(
  {userId: 1, conversationId: 1},
  {name: 'uniq_user_conversation', unique: true}
);
