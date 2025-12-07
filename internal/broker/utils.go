package broker

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sync"
)

type LogEntry struct {
	Time    string `json:"time"`
	Level   string `json:"level"`
	Source  string `json:"source"`
	Msg     string `json:"msg"`
	Topic   string `json:"topic"`
	Payload string `json:"payload"`
	// UnixTime int64  `json:"time"` // if conflicting field, handle differently
}

func ReadLogs(filePath string) []LogEntry {

	file, err := os.OpenFile(filePath, os.O_RDONLY, 0644)

	var logs []LogEntry

	if err != nil {
		panic(fmt.Errorf("error openning topic data file, %w", err))
	}

	scanner := bufio.NewScanner(file)

	for scanner.Scan() {
		log := scanner.Text()
		var entry LogEntry
		err = json.Unmarshal([]byte(log), &entry)
		if err != nil {
			panic(fmt.Errorf("error parsing log entry, %w", err))
		}

		fmt.Println(entry.Msg, entry.Topic, entry.Payload)

		logs = append(logs, entry)
	}

	return logs
}

func RePublish(data []LogEntry, b *Broker) {

	var wg sync.WaitGroup

	for _, log := range data {
		wg.Add(1)
		go func(log LogEntry) {
			defer wg.Done()
			fmt.Println("Re-publishing", log.Payload, "at", log.Topic)
			b.Publish(log.Topic, log.Payload)
		}(log)
	}

	wg.Wait() // waits for all goroutine to finish

	fmt.Println("All published!")

}
