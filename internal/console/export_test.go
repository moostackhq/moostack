package console

func (c *Console) IssueToken() string {
	return c.tokens.issue()
}

func (c *Console) Kept() (tokens, sessions int) {
	c.tokens.mu.Lock()
	defer c.tokens.mu.Unlock()
	c.sessions.mu.Lock()
	defer c.sessions.mu.Unlock()
	return len(c.tokens.ends), len(c.sessions.ends)
}
