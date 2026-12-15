CREATE TABLE conversation_links (
    conversation_id INTEGER NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    link_kind TEXT NOT NULL,
    agent TEXT NOT NULL,
    external_id TEXT NOT NULL,
    PRIMARY KEY (conversation_id, link_kind, agent, external_id)
);

CREATE INDEX idx_conversation_links_target ON conversation_links(link_kind, agent, external_id);
CREATE INDEX idx_conv_agent_external_id ON conversations(agent, external_id);
