package broker

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

type Broker struct {
	mu            *sync.Mutex
	subscribers   map[string][]*Subscriber
	EnableStorage bool
}

type Subscriber struct {
	Channel   chan any
	SubId     string
	Timestamp time.Time
}

func NewBroker() Broker {

	return Broker{
		mu:            &sync.Mutex{},
		subscribers:   make(map[string][]*Subscriber),
		EnableStorage: false,
	}
}

func (b *Broker) AddSubscriber(topic string, s *Subscriber) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.subscribers[topic] = append(b.subscribers[topic], s)
}

func (b *Broker) removeSubscriber(topic string, s *Subscriber) {

	subList := b.subscribers[topic]
	for index, v := range subList {
		if v == s {
			b.subscribers[topic] = append(b.subscribers[topic][0:index], b.subscribers[topic][index+1:]...)
			break
		}
	}
}

func (b *Broker) getSubscriber(topic string, id string) *Subscriber {

	subList := b.subscribers[topic]
	fmt.Println(subList)
	for _, v := range subList {
		println(v.SubId)
		if v.SubId == id {
			return v
		}
	}

	return nil
}

func (b *Broker) Subscribe(topic string, subID string) *Subscriber {
	// applying locks here because we are handling the subscribers map, which is a shared resource among
	// multiple goroutines, and we don't want any race conditions due to several push amd pull operations of this map
	// from different goroutines
	b.mu.Lock()
	defer b.mu.Unlock()

	sub := &Subscriber{
		Channel:   make(chan any, CHANNEL_SIZE),
		SubId:     subID,
		Timestamp: time.Now(),
	}

	if len(b.subscribers[topic]) > 0 {
		b.subscribers[topic] = append(b.subscribers[topic], sub)
	} else {
		b.subscribers[topic] = []*Subscriber{}
		b.subscribers[topic] = append(b.subscribers[topic], sub)
	}
	println("Subscribed to topic", topic, sub, b.subscribers[topic])
	return sub
}

func (b *Broker) Publish(topic string, payload any) error {
	b.mu.Lock()
	// Copy subscribers to avoid holding lock during IO/sending (if we were doing that)
	// But here we just iterate and send to channel, which is fast unless channel is full.
	// However, sending to channel can block if full. We shouldn't hold lock while blocking.
	// So let's copy the slice.
	subs := make([]*Subscriber, len(b.subscribers[topic]))
	copy(subs, b.subscribers[topic])
	if len(subs) == 0 {
		return fmt.Errorf("no subscribers for this topic %s", topic)
	}
	b.mu.Unlock()

	// TODO: Buffer Handling:
	// Drop Oldest: Drop the oldest message to make room for the new one.
	// Disconnect: If the buffer is full, assume the client is dead/stuck and disconnect them.

	var wg sync.WaitGroup
	// println("subscribers for this topic", topic, " -> ", subs) // Removed for cleaner logs
	for _, sub := range subs {
		wg.Add(1)
		go func(s *Subscriber, p any) {
			defer wg.Done()
			println("Payload inserted", p)
			s.Timestamp = time.Now()

			select {
			case s.Channel <- p: // non-blocking send
				s.Timestamp = time.Now()
			default:
				// buffer full -> either drop or remove oldest inactive subscriber
				// OR drop current message

				// find and remove oldest, inactive subscriber if inactivity is more than a month
				var hasFound bool = false
				for _, sub := range subs {
					if time.Since(sub.Timestamp).Hours() > 24*30 {
						b.UnSubscribe(topic, sub.SubId)
						hasFound = true
						break
					}
				}
				if !hasFound {
					s.Channel <- p
				} else {
					fmt.Println("Buffer full, dropping message for subscriber", s.SubId)
				}
			}
		}(sub, payload)
	}

	wg.Wait()
	println("All published!")

	// store message
	if b.EnableStorage {
		log, err := Logger("payload.log")

		if err != nil {
			return fmt.Errorf("error while creating instance of slog %w", err)
		}

		log.Info(fmt.Sprintf("command :%s", "PUBLISH"), "topic", topic, "payload", payload)
	}

	return nil
}

func (b *Broker) Consume(topic string, subID string) (any, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	s := b.getSubscriber(topic, subID)

	if s == nil {
		return nil, fmt.Errorf("couldn't find subscriber on this topic %s", topic)
	}

	// TODO: check disabled for now
	// if len(s.Channel) == 0 {
	// 	return nil, fmt.Errorf("buffer is empty")
	// }

	data := <-s.Channel // read data from channel
	println("Data consumed :", data)
	return data, nil
}

func (b *Broker) UnSubscribe(topic string, id string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	sub := b.getSubscriber(topic, id)
	if sub == nil {
		err := errors.New("subscriber not found")
		panic(err)
	}
	close(sub.Channel)
	b.removeSubscriber(topic, sub)
}
