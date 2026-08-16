package main

import (
	"bufio"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
)

// Message represents a chat message.
type Message struct {
	Sender  string
	Content string
}

// Client represents one connected chat user.
type Client struct {
	Username string
	Messages chan string
	Done     chan struct{}
}

// Server manages all connected clients.
type Server struct {
	clients map[string]*Client

	joinCh   chan joinRequest
	sendCh   chan sendRequest
	removeCh chan removeRequest
	stopCh   chan struct{}

	mu sync.Mutex
	wg sync.WaitGroup
}

// Requests sent to the server.
type joinRequest struct {
	username string
	result   chan error
}

type sendRequest struct {
	username string
	message  string
}

type removeRequest struct {
	username string
	result   chan error
}

// printMu prevents multiple goroutines from printing at the same time.
var printMu sync.Mutex

func safePrint(format string, args ...interface{}) {
	printMu.Lock()
	defer printMu.Unlock()

	fmt.Printf(format, args...)
}

// ---------------- CLIENT ----------------

func startClient(client *Client, wg *sync.WaitGroup) {
	wg.Add(1)

	go func() {
		defer wg.Done()

		for {
			select {
			case message := <-client.Messages:
				safePrint("\n[%s] %s\n> ", client.Username, message)

			case <-client.Done:
				return
			}
		}
	}()
}

// ---------------- SERVER ----------------

func (s *Server) run() {
	for {
		select {

		// A new user wants to join.
		case request := <-s.joinCh:
			s.mu.Lock()

			// Reject duplicate usernames.
			if _, exists := s.clients[request.username]; exists {
				s.mu.Unlock()
				request.result <- fmt.Errorf("username '%s' already exists", request.username)
				continue
			}

			client := &Client{
				Username: request.username,
				Messages: make(chan string, 20),
				Done:     make(chan struct{}),
			}

			s.clients[request.username] = client

			s.mu.Unlock()

			// Start this user's client goroutine.
			startClient(client, &s.wg)

			// Notify all existing users except the new user.
			s.mu.Lock()

			for name, other := range s.clients {
				if name != request.username {
					other.Messages <- fmt.Sprintf(
						"User %s joined the chat.",
						request.username,
					)
				}
			}

			s.mu.Unlock()

			request.result <- nil

		// A user wants to send a message.
		case request := <-s.sendCh:
			s.mu.Lock()

			sender, exists := s.clients[request.username]

			if !exists {
				s.mu.Unlock()
				continue
			}

			// Send the message to everyone except sender.
			for name, client := range s.clients {
				if name != request.username {
					client.Messages <- fmt.Sprintf(
						"%s: %s",
						sender.Username,
						request.message,
					)
				}
			}

			s.mu.Unlock()

		// A user wants to leave.
		case request := <-s.removeCh:
			s.mu.Lock()

			client, exists := s.clients[request.username]

			if !exists {
				s.mu.Unlock()
				request.result <- fmt.Errorf("user '%s' does not exist", request.username)
				continue
			}

			delete(s.clients, request.username)

			// Tell this user's goroutine to stop.
			close(client.Done)

			// Notify remaining users.
			for _, other := range s.clients {
				other.Messages <- fmt.Sprintf(
					"User %s left the chat.",
					request.username,
				)
			}

			s.mu.Unlock()

			request.result <- nil

		// Server shutdown.
		case <-s.stopCh:
			s.mu.Lock()

			for _, client := range s.clients {
				close(client.Done)
			}

			s.clients = make(map[string]*Client)

			s.mu.Unlock()

			return
		}
	}
}

// ---------------- COMMANDS ----------------

func printHelp() {
	fmt.Println(`
Commands:
  join <username>       Create a new chat user and connect them
  users                 List all connected users
  select <username>     Choose which user you're acting as
  send <message>        Send a message as the currently selected user
  remove <username>     Disconnect a user
  who                   Show the currently selected user
  help                  Show this help text
  quit / exit           Gracefully shut down and exit
`)
}

func main() {
	server := &Server{
		clients:  make(map[string]*Client),
		joinCh:   make(chan joinRequest),
		sendCh:   make(chan sendRequest),
		removeCh: make(chan removeRequest),
		stopCh:   make(chan struct{}),
	}

	// Start the server goroutine.
	go server.run()

	// Handle Ctrl+C.
	signalCh := make(chan os.Signal, 1)
	signal.Notify(signalCh, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-signalCh
		safePrint("\n\nShutting down...\n")

		close(server.stopCh)

		server.wg.Wait()

		safePrint("Goodbye!\n")
		os.Exit(0)
	}()

	printHelp()

	var selectedUser string

	scanner := bufio.NewScanner(os.Stdin)

	for {
		fmt.Print("> ")

		if !scanner.Scan() {
			break
		}

		input := strings.TrimSpace(scanner.Text())

		if input == "" {
			continue
		}

		parts := strings.SplitN(input, " ", 2)
		command := strings.ToLower(parts[0])

		switch command {

		// ---------------- JOIN ----------------
		case "join":
			if len(parts) < 2 || strings.TrimSpace(parts[1]) == "" {
				fmt.Println("Usage: join <username>")
				continue
			}

			username := strings.TrimSpace(parts[1])

			result := make(chan error)

			server.joinCh <- joinRequest{
				username: username,
				result:   result,
			}

			err := <-result

			if err != nil {
				fmt.Println(err)
				continue
			}

			selectedUser = username

			fmt.Printf("%s has joined the chat.\n", username)
			fmt.Printf("(now acting as %s)\n", username)

		// ---------------- USERS ----------------
		case "users":
			server.mu.Lock()

			if len(server.clients) == 0 {
				fmt.Println("No connected users.")
			} else {
				for username := range server.clients {
					if username == selectedUser {
						fmt.Printf("* %s\n", username)
					} else {
						fmt.Printf("  %s\n", username)
					}
				}
			}

			server.mu.Unlock()

		// ---------------- SELECT ----------------
		case "select":
			if len(parts) < 2 {
				fmt.Println("Usage: select <username>")
				continue
			}

			username := strings.TrimSpace(parts[1])

			server.mu.Lock()
			_, exists := server.clients[username]
			server.mu.Unlock()

			if !exists {
				fmt.Printf("User '%s' does not exist.\n", username)
				continue
			}

			selectedUser = username
			fmt.Printf("now acting as %s\n", username)

		// ---------------- SEND ----------------
		case "send":
			if selectedUser == "" {
				fmt.Println("No user selected.")
				continue
			}

			if len(parts) < 2 || strings.TrimSpace(parts[1]) == "" {
				fmt.Println("Usage: send <message>")
				continue
			}

			message := strings.TrimSpace(parts[1])

			server.sendCh <- sendRequest{
				username: selectedUser,
				message:  message,
			}

			// Display the sender's own message locally.
			fmt.Printf("%s: %s\n", selectedUser, message)

		// ---------------- REMOVE ----------------
		case "remove":
			if len(parts) < 2 {
				fmt.Println("Usage: remove <username>")
				continue
			}

			username := strings.TrimSpace(parts[1])

			result := make(chan error)

			server.removeCh <- removeRequest{
				username: username,
				result:   result,
			}

			err := <-result

			if err != nil {
				fmt.Println(err)
				continue
			}

			fmt.Printf("%s has left the chat.\n", username)

			if selectedUser == username {
				selectedUser = ""
			}

		// ---------------- WHO ----------------
		case "who":
			if selectedUser == "" {
				fmt.Println("acting as: none")
			} else {
				fmt.Printf("acting as: %s\n", selectedUser)
			}

		// ---------------- HELP ----------------
		case "help":
			printHelp()

		// ---------------- EXIT ----------------
		case "quit", "exit":
			fmt.Println("Shutting down...")

			close(server.stopCh)

			server.wg.Wait()

			fmt.Println("Goodbye!")
			return

		default:
			fmt.Println("Unknown command. Type 'help' for available commands.")
		}
	}
}