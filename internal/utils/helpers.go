package utils

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

type LogEntry struct {
	Time    string `json:"time"`
	Level   string `json:"level"`
	Source  string `json:"source"`
	Msg     string `json:"msg"`
	Topic   string `json:"topic"`
	Payload string `json:"payload"`
}

func retrieveBackUpData() any {

	// get logs
	file, _ := os.Open("payload.log")
	defer file.Close()

	decoder := json.NewDecoder(file)

	var filteredLogs []map[string]any = []map[string]any{}

	// parse each log
	for decoder.More() {
		var entry map[string]any
		if err := decoder.Decode(&entry); err != nil {
			fmt.Println("Error parsing log:", err)
			continue
		}

		currentTime := time.Now()
		entryTime, err := time.Parse(time.RFC3339Nano, entry["time"].(string))
		if err != nil {
			fmt.Println("Error parsing time:", err)
			continue
		}
		if entryTime.After(currentTime) || entryTime.Equal(currentTime) {
			// handle the entry
			filteredLogs = append(filteredLogs, entry)
		}
	}

	seen := make(map[string]bool)
	uniqueTopics := []string{}
	topic_data := make(map[string]any)

	for _, log := range filteredLogs {
		topic := log["topic"].(string)
		if !seen[topic] {
			seen[topic] = true
			uniqueTopics = append(uniqueTopics, topic)
		}
	}

	return topic_data
}
