import Database from "better-sqlite3";

export interface Message {
	id: number;
	channel: string;
	sender: string;
	recipient: string;
	content: string;
	created_at: number;
	delivered: number;
}

export function openDb(dbPath: string): Db {
	const db = new Database(dbPath);
	db.pragma("journal_mode = WAL");
	db.exec(`
    CREATE TABLE IF NOT EXISTS messages (
      id         INTEGER PRIMARY KEY AUTOINCREMENT,
      channel    TEXT    NOT NULL,
      sender     TEXT    NOT NULL,
      recipient  TEXT    NOT NULL,
      content    TEXT    NOT NULL,
      created_at INTEGER NOT NULL,
      delivered  INTEGER NOT NULL DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS channels (
      name       TEXT    NOT NULL,
      agent_id   TEXT    NOT NULL,
      joined_at  INTEGER NOT NULL,
      PRIMARY KEY (name, agent_id)
    );
    CREATE INDEX IF NOT EXISTS idx_messages_pending
      ON messages(recipient, delivered, created_at);
  `);
	return new Db(db);
}

export class Db {
	private readonly db: Database.Database;
	constructor(db: Database.Database) {
		this.db = db;
	}

	joinChannel(channel: string, agentId: string): string[] {
		this.db
			.prepare("INSERT OR IGNORE INTO channels (name, agent_id, joined_at) VALUES (?, ?, ?)")
			.run(channel, agentId, Date.now());
		return this.getChannelMembers(channel);
	}

	getChannelMembers(channel: string): string[] {
		const rows = this.db
			.prepare("SELECT agent_id FROM channels WHERE name = ?")
			.all(channel) as { agent_id: string }[];
		return rows.map((r) => r.agent_id);
	}

	isAgentInChannel(channel: string, agentId: string): boolean {
		const row = this.db
			.prepare("SELECT 1 FROM channels WHERE name = ? AND agent_id = ?")
			.get(channel, agentId);
		return row !== undefined;
	}

	removeAgentFromChannels(agentId: string): string[] {
		const rows = this.db
			.prepare("SELECT name FROM channels WHERE agent_id = ? ORDER BY name ASC")
			.all(agentId) as { name: string }[];
		this.db.prepare("DELETE FROM channels WHERE agent_id = ?").run(agentId);
		return rows.map((r) => r.name);
	}

	writeMessage(channel: string, sender: string, recipient: string, content: string): number {
		const result = this.db
			.prepare(
				"INSERT INTO messages (channel, sender, recipient, content, created_at) VALUES (?, ?, ?, ?, ?)",
			)
			.run(channel, sender, recipient, content, Date.now());
		return result.lastInsertRowid as number;
	}

	getPendingMessages(recipient: string): Message[] {
		return this.db
			.prepare(
				"SELECT * FROM messages WHERE recipient = ? AND delivered = 0 ORDER BY created_at ASC",
			)
			.all(recipient) as Message[];
	}

	markDelivered(id: number): void {
		this.db.prepare("UPDATE messages SET delivered = 1 WHERE id = ? AND delivered = 0").run(id);
	}

	markManyDelivered(ids: number[]): void {
		if (ids.length === 0) return;
		const placeholders = ids.map(() => "?").join(", ");
		this.db
			.prepare(`UPDATE messages SET delivered = 1 WHERE id IN (${placeholders}) AND delivered = 0`)
			.run(...ids);
	}

	pruneDelivered(olderThanMs = 86_400_000): void {
		const cutoff = Date.now() - olderThanMs;
		this.db.prepare("DELETE FROM messages WHERE delivered = 1 AND created_at < ?").run(cutoff);
	}

	close(): void {
		this.db.close();
	}
}
