package broker

import (
	"encoding/json"
	"fmt"
	"net"
)

func ack(data AckCommand, conn net.Conn) error {
	ackData, err := json.Marshal(data)
	fmt.Println(data.Reason)
	if err != nil {
		return fmt.Errorf("failed to marshal data, %w", err)
	}

	_, err2 := conn.Write(append(ackData, '\n'))

	if err2 != nil {
		return fmt.Errorf("failed to write back to connection, %w", err2)
	}

	return nil
}

// publish function
// subscriber function
func StartServer(b *Broker, data BrokerCommand, conn net.Conn) {

	topic := data.Topic

	command := data.Command
	subID := data.SubId

	fmt.Printf("\n")
	fmt.Println(command)
	// fmt.Println(topic, subID, b.subscribers) // Removed for cleaner logs

	switch command {

	case SUBSCRIBE:
		println("Subscribing on topic", topic)
		// sub := b.Subscribe(topic, subID)
		b.Subscribe(topic, subID)
		ack(AckCommand{Status: 1}, conn)

		// Push Model: Start a goroutine to push messages to the client
		// go func() {
		// 	// Ensure we unsubscribe when this loop exits (e.g. connection closed)
		// 	defer b.UnSubscribe(topic, subID)

		// 	for msg := range sub.Channel {
		// 		// Marshal the payload
		// 		// We might want to wrap it in a standard structure so client knows it's a message
		// 		// For now, just sending the payload as requested by the prompt's implied simple protocol
		// 		// or maybe we should send a BrokerCommand-like structure?
		// 		// The original client expected just the payload in Consume.
		// 		// Let's send just the payload for now, or maybe wrapped.
		// 		// The client reads `var msg any`.

		// 		jsonData, err := json.Marshal(msg)
		// 		if err != nil {
		// 			fmt.Println("Failed to marshal message:", err)
		// 			continue
		// 		}

		// 		_, err = conn.Write(append(jsonData, '\n'))
		// 		if err != nil {
		// 			fmt.Println("Failed to write to connection (client disconnected?):", err)
		// 			return // Exit loop, triggers defer UnSubscribe
		// 		}
		// 	}
		// }()

	case PUBLISH:
		println("publishing on topic", topic, data.Payload)
		err := b.Publish(topic, data.Payload)
		if err == nil {
			ack(AckCommand{Status: 1}, conn)
		} else {
			println("err is ===>", err.Error())
			ack(AckCommand{Status: 0, Reason: err.Error()}, conn)
		}

	case CONSUME:
		println("consuming on topic", topic, subID)
		data, err := b.Consume(topic, subID)

		if err != nil {
			if err.Error() == EMPTY_BROKER_ERROR {
				// TODO: send signal that buffer is empty
				data = "EMPTY_BROKER_ERROR"
			} else {
				panic(err)
			}
		}

		jsonData, err := json.Marshal(data)
		if err != nil {
			panic(fmt.Errorf("failed to marshal payload, %w", err))
		}

		conn.Write(append(jsonData, '\n')) // write back to connection
	}

	fmt.Println("*************************")

}
