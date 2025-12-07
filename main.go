package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"strconv"

	"github.com/mayukh551/go_broker/internal/broker"
)

var isRestarted bool = true

const PORT = 8080

func main() {

	portStr := strconv.FormatInt(int64(PORT), 10)

	ln, err := net.Listen("tcp", "localhost:"+portStr)

	if err != nil {
		panic(fmt.Errorf("error listening on port 8080, %w", err))
	}

	fmt.Println("Broker listening on port", PORT)

	fmt.Println("Creating new broker")

	fmt.Println("\n******************\n")

	var b broker.Broker = broker.NewBroker()

	if isRestarted {
		// get all data for different sub channel
		toPublishData := broker.ReadLogs("payload.log")

		// TODO: what to do with stored data?
		// - publish data into given topics
		broker.RePublish(toPublishData, &b)
	}

	// start a infinite loop to always accept connection and read data
	for {
		conn, err := ln.Accept()

		if err != nil {
			fmt.Println("Error accepting new connection:", err)
			continue
		}

		// Handle connection in a separate goroutine immediately
		go func(c net.Conn) {
			// SEND Back Acknowledgement for connection request received
			feedback, err := json.Marshal("ok")

			if err != nil {
				fmt.Println("Error marshalling feedback data:", err)
				c.Close()
				return
			}

			_, err = c.Write(append(feedback, '\n'))

			if err != nil {
				fmt.Println("Error sending connection received acknowledgement:", err)
				c.Close()
				return
			}

			fmt.Println("Feedback sent")

			reader := bufio.NewScanner(c)

			fmt.Println("Listening for auth creds...")
			if reader.Scan() { // Only read once for auth

				msg := reader.Text()
				var authCmd broker.AuthCommand
				err := json.Unmarshal([]byte(msg), &authCmd)

				fmt.Println(" During Auth ", authCmd)

				if err != nil {
					fmt.Println("Fail to unmarshal AuthCommand", "error", err)
					c.Close()
					return
				}

				fmt.Println("Recevied Auth payload!")

				// Unmarshal into map to check for IsAuth field
				var dataMap map[string]any
				if err := json.Unmarshal([]byte(msg), &dataMap); err != nil {
					fmt.Println("Error unmarshalling to map:", err)
					c.Close()
					return
				}

				if dataMap["IsAuth"] == true {

					fmt.Println("Auth Command Recieved!", "payload", dataMap)

					isPasswordCorrect := true // TODO: Hardcoded for now

					if isPasswordCorrect {
						acceptedMsg, _ := json.Marshal("ACCEPTED")
						fmt.Println("Auth Creds ACCEPTED")
						_, err = c.Write(append(acceptedMsg, '\n'))

						if err != nil {
							fmt.Println("Error sending auth acceptance:", err)
							c.Close()
							return
						}

					} else {

						rejectedMsg, _ := json.Marshal("REJECTED")
						fmt.Println("Auth Creds REJECTED")
						_, err = c.Write(append(rejectedMsg, '\n'))

						if err != nil {
							fmt.Println("Error sending auth rejection:", err)
						}
						c.Close()
						return // rejecting this connection due to invalid authentication
					}

					if authCmd.EnableStorage {
						// Note: Modifying 'b' here is technically a race if 'b' is shared and mutable.
						// However, EnableStorage seems global. For now, we'll leave it but be aware.
						// Ideally, this should be per-connection or handled safely.
						// b.EnableStorage = true // Commented out to avoid global side effect race for now
					}

					println("New connection accepted")
					handleConnection(c, &b)
				}
			}
		}(conn)
	}
}

func handleConnection(conn net.Conn, b *broker.Broker) {

	defer conn.Close()
	// connID := uuid.New().String() // TODO: learn adding context without passing arguments manually to every function
	log, err := broker.Logger("broker.log")

	if err != nil {
		panic(err)
	}

	log.Info("Got new connection")
	println("Got new Connection")

	reader := bufio.NewScanner(conn) // helps to efficiently read or write data

	for reader.Scan() { // moves to next token.
		msg := reader.Text()
		fmt.Printf("\n")

		log.Info("Message Recieved", "payload", msg)
		println("Message Recieved", "payload", msg)

		var data broker.BrokerCommand
		err := json.Unmarshal([]byte(msg), &data)

		if err != nil {
			fmt.Println("error unmarshalling payload from client")
		}

		log.Info("Broker Command Recieved!", "payload", data)
		fmt.Println("Broker Command Recieved!", "payload", data)

		broker.StartServer(b, data, conn)

	}
}
