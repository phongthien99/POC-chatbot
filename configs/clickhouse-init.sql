CREATE TABLE IF NOT EXISTS chatbot.chat_messages
(
    chat_id    String,
    message_id String,
    session_id String,
    role       LowCardinality(String),
    content    String,
    created_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (chat_id, created_at);
