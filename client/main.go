package main

import (
	"bufio"
	"fmt"
	"net/rpc"
	"os"
	"strings"
	"time"
)

// These structs must match the structs used by the server.

type Message struct {
	Sender  string
	Content string
}

type JoinArgs struct {
	Username string
}

type SendArgs struct {
	Username string
	Message  string
}

type UserArgs struct {
	Username string
}

type PollArgs struct {
	Username string
}

func main() {
	// Connect to the RPC server.
	client, err := rpc.Dial("tcp", "localhost:1234")
	if err != nil {
		fmt.Println("Could not connect to server:", err)
		return
	}
	defer client.Close()

	fmt.Println("Connected to chat server.")

	// Ask for username.
	scanner := bufio.NewScanner(os.Stdin)

	fmt.Print("Enter username: ")
	scanner.Scan()

	username := strings.TrimSpace(scanner.Text())

	if username == "" {
		fmt.Println("Username cannot be empty.")
		return
	}

	// Join the chat.
	var reply string

	err = client.Call(
		"ChatServer.Join",
		JoinArgs{Username: username},
		&reply,
	)

	if err != nil {
		fmt.Println("Could not join:", err)
		return
	}

	fmt.Printf("Welcome, %s!\n", username)

	// Start polling for messages in a separate goroutine.
	go pollMessages(client, username)

	printHelp()

	// Main command loop.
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

		case "send":
			if len(parts) < 2 || strings.TrimSpace(parts[1]) == "" {
				fmt.Println("Usage: send <message>")
				continue
			}

			message := strings.TrimSpace(parts[1])

			err := client.Call(
				"ChatServer.SendMessage",
				SendArgs{
					Username: username,
					Message:  message,
				},
				&reply,
			)

			if err != nil {
				fmt.Println("Error:", err)
				continue
			}

			// Show the sender's own message locally.
			fmt.Printf("%s: %s\n", username, message)

		case "users":
			var users []string

			err := client.Call(
				"ChatServer.GetUsers",
				struct{}{},
				&users,
			)

			if err != nil {
				fmt.Println("Error:", err)
				continue
			}

			fmt.Println("Connected users:")

			for _, user := range users {
				if user == username {
					fmt.Printf("* %s\n", user)
				} else {
					fmt.Printf("  %s\n", user)
				}
			}

		case "help":
			printHelp()

		case "quit", "exit":
			// Tell the server that we are leaving.
			err := client.Call(
				"ChatServer.Leave",
				UserArgs{Username: username},
				&reply,
			)

			if err != nil {
				fmt.Println("Error:", err)
			}

			fmt.Println("Goodbye!")
			return

		default:
			fmt.Println("Unknown command. Type 'help'.")
		}
	}
}

// pollMessages repeatedly asks the server for new messages.
func pollMessages(client *rpc.Client, username string) {

	for {
		var messages []Message

		err := client.Call(
			"ChatServer.GetMessages",
			PollArgs{Username: username},
			&messages,
		)

		if err != nil {
			return
		}

		// Display all new messages.
		for _, message := range messages {
			fmt.Printf("\n%s: %s\n> ", message.Sender, message.Content)
		}

		// Wait before polling again.
		time.Sleep(500 * time.Millisecond)
	}
}

func printHelp() {
	fmt.Println(`
Commands:
  send <message>    Send a message
  users             List connected users
  help              Show commands
  quit              Leave the chat
`)
}