package broker

type BrokerCommand struct {
	Command string `json:"command"`
	Payload any    `json:"payload"`
	Topic   string `json:"topic"`
	Id      string `json:"id"`
	SubId   string `json:"subId"`
}

type AckCommand struct {
	Status int `json:"status"` // 1 -> Ok, 0 -> Failure
	Reason string
}

type AuthCommand struct {
	Username      string `json:"username"`
	Password      string `json:"password"`
	EnableStorage bool   `json:"enableStorage"`
}
