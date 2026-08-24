package main

import (
	"fmt"
	"net"
	"net/rpc"
	"sync"
)

// Message is a chat message.
type Message struct {
	Sender  string
	Content string
}

// JoinArgs contains information needed to join.
type JoinArgs struct {
	Username string
}

// SendArgs contains information needed to send a message.
type SendArgs struct {
	Username string
	Message  string
}

// UserArgs is used when we only need a username.
type UserArgs struct {
	Username string
}

// PollArgs is used when a client asks for new messages.
type PollArgs struct {
	Username string
}

// ChatServer stores the chat state.
type ChatServer struct {
	mu       sync.Mutex
	users    map[string]bool
	messages map[string][]Message
}

// Join adds a new user.
func (s *ChatServer) Join(args JoinArgs, reply *string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.users[args.Username] {
		return fmt.Errorf("username '%s' already exists", args.Username)
	}

	s.users[args.Username] = true
	s.messages[args.Username] = []Message{}

	// Notify all other users.
	for username := range s.users {
		if username != args.Username {
			s.messages[username] = append(
				s.messages[username],
				Message{
					Sender:  "SYSTEM",
					Content: fmt.Sprintf("User %s joined the chat.", args.Username),
				},
			)
		}
	}

	*reply = "joined successfully"
	return nil
}

// SendMessage sends a message to all other users.
func (s *ChatServer) SendMessage(args SendArgs, reply *string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.users[args.Username] {
		return fmt.Errorf("user '%s' is not connected", args.Username)
	}

	for username := range s.users {
		if username != args.Username {
			s.messages[username] = append(
				s.messages[username],
				Message{
					Sender:  args.Username,
					Content: args.Message,
				},
			)
		}
	}

	*reply = "message sent"
	return nil
}

// GetUsers returns all connected users.
func (s *ChatServer) GetUsers(_ struct{}, reply *[]string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	*reply = []string{}

	for username := range s.users {
		*reply = append(*reply, username)
	}

	return nil
}

// GetMessages returns messages waiting for a user.
func (s *ChatServer) GetMessages(args PollArgs, reply *[]Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.users[args.Username] {
		return fmt.Errorf("user '%s' is not connected", args.Username)
	}

	// Give the client all waiting messages.
	*reply = s.messages[args.Username]

	// Clear them after sending them.
	s.messages[args.Username] = []Message{}

	return nil
}

// Leave removes a user.
func (s *ChatServer) Leave(args UserArgs, reply *string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.users[args.Username] {
		return fmt.Errorf("user '%s' is not connected", args.Username)
	}

	delete(s.users, args.Username)
	delete(s.messages, args.Username)

	// Notify remaining users.
	for username := range s.users {
		s.messages[username] = append(
			s.messages[username],
			Message{
				Sender:  "SYSTEM",
				Content: fmt.Sprintf("User %s left the chat.", args.Username),
			},
		)
	}

	*reply = "left successfully"
	return nil
}

func main() {
	server := &ChatServer{
		users:    make(map[string]bool),
		messages: make(map[string][]Message),
	}

	// Register the server with Go RPC.
	rpc.Register(server)

	// Listen for clients.
	listener, err := net.Listen("tcp", ":1234")
	if err != nil {
		fmt.Println("Error starting server:", err)
		return
	}
	defer listener.Close()

	fmt.Println("Chat server started on port 1234")
	fmt.Println("Waiting for clients...")

	// Accept RPC clients continuously.
	for {
		connection, err := listener.Accept()
		if err != nil {
			fmt.Println("Connection error:", err)
			continue
		}

		// Handle each client connection concurrently.
		go rpc.ServeConn(connection)
	}
}