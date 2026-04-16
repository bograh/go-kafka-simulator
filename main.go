package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/IBM/sarama"
)

// ---------------------------------------------------------------------------
// JSON envelope — every Kafka message the Spring app accepts must look like:
//   { "action": "...", "data": { ... } }
// ---------------------------------------------------------------------------

type Envelope struct {
	Action string      `json:"action"`
	Data   interface{} `json:"data"`
}

// ---------------------------------------------------------------------------
// Per-topic DTO types (field names match Spring @JsonProperty annotations)
// ---------------------------------------------------------------------------

// employee_added -------------------------------------------------------

type EmployeeInfo struct {
	UserID       int64 `json:"user_id"`
	OfficeID     int64 `json:"office_id"`
	DepartmentID int64 `json:"department_id"`
	PositionID   int64 `json:"position_id"`
	Active       bool  `json:"active"`
}

type BioData struct {
	FirstName    string `json:"first_name"`
	LastName     string `json:"last_name"`
	OtherName    string `json:"other_name,omitempty"`
	FullName     string `json:"full_name"`
	ProfileImage string `json:"profile_image,omitempty"`
	Deleted      bool   `json:"deleted"`
}

type EmployeeAddedContact struct {
	WorkEmail string `json:"work_email"`
}

type EmployeeAddedData struct {
	EmployeeInfo EmployeeInfo         `json:"employeeInfo"`
	BioData      BioData              `json:"bioData"`
	Contact      EmployeeAddedContact `json:"contact"`
}

// employee_bio ----------------------------------------------------------

type EmployeeBioData struct {
	UserID       int64  `json:"user_id"`
	FirstName    string `json:"first_name"`
	LastName     string `json:"last_name"`
	OtherName    string `json:"other_name,omitempty"`
	FullName     string `json:"full_name"`
	ProfileImage string `json:"profile_image,omitempty"`
	Deleted      bool   `json:"deleted"`
}

// employee_job_info -----------------------------------------------------

type EmployeeJobInfoData struct {
	UserID       int64 `json:"user_id"`
	DepartmentID int64 `json:"department_id"`
	OfficeID     int64 `json:"office_id"`
	Active       bool  `json:"active"`
}

// employee_contact ------------------------------------------------------

type EmployeeContactData struct {
	UserID       int64  `json:"user_id"`
	WorkEmail    string `json:"work_email"`
	PhoneNumber1 string `json:"phone_number_1"`
}

// employee_identification -----------------------------------------------

type EmployeeIdentificationData struct {
	UserID               int64  `json:"user_id"`
	Type                 string `json:"type"`
	IdentificationNumber string `json:"identification_number"`
	CreatedAt            string `json:"created_at,omitempty"`
	UpdatedAt            string `json:"updated_at,omitempty"`
}

// department ------------------------------------------------------------

type DepartmentData struct {
	ID             int64  `json:"id"`
	DepartmentName string `json:"department_name"`
	Codename       string `json:"codename"`
	Deleted        bool   `json:"deleted"`
	UserID         *int64 `json:"user_id,omitempty"`
}

// position --------------------------------------------------------------

type PositionData struct {
	ID           int64  `json:"id"`
	PositionName string `json:"position_name"`
	Deleted      bool   `json:"deleted"`
}

// ---------------------------------------------------------------------------
// Scenario catalogue — tells the onboarding story of employee 101
// ---------------------------------------------------------------------------

type Scenario struct {
	Topic  string
	Action string
	Data   interface{}
}

func buildScenarios() []Scenario {
	managerID := int64(50)

	return []Scenario{
		// 1. Create the Engineering department (manager = user 50)
		{
			Topic:  "department",
			Action: "create",
			Data: DepartmentData{
				ID:             1,
				DepartmentName: "Engineering",
				Codename:       "ENG",
				Deleted:        false,
				UserID:         &managerID,
			},
		},
		// 2. Create the Software Engineer position
		{
			Topic:  "position",
			Action: "create",
			Data: PositionData{
				ID:           3,
				PositionName: "Software Engineer",
				Deleted:      false,
			},
		},
		// 3. Onboard Jane Doe (user 101)
		{
			Topic:  "employee_added",
			Action: "create",
			Data: EmployeeAddedData{
				EmployeeInfo: EmployeeInfo{
					UserID:       101,
					OfficeID:     2,
					DepartmentID: 1,
					PositionID:   3,
					Active:       true,
				},
				BioData: BioData{
					FirstName: "Jane",
					LastName:  "Doe",
					OtherName: "Q",
					FullName:  "Jane Q Doe",
					Deleted:   false,
				},
				Contact: EmployeeAddedContact{
					WorkEmail: "jane.doe@amalitech.com",
				},
			},
		},
		// 4. Jane changes her last name after marriage
		{
			Topic:  "employee_bio",
			Action: "update",
			Data: EmployeeBioData{
				UserID:    101,
				FirstName: "Jane",
				LastName:  "Doe-Smith",
				OtherName: "Q",
				FullName:  "Jane Q Doe-Smith",
				Deleted:   false,
			},
		},
		// 5. Update work contact details
		{
			Topic:  "employee_contact",
			Action: "update",
			Data: EmployeeContactData{
				UserID:       101,
				WorkEmail:    "jane.doe-smith@amalitech.com",
				PhoneNumber1: "+233201234567",
			},
		},
		// 6. Confirm job placement in department 1, office 2
		{
			Topic:  "employee_job_info",
			Action: "update",
			Data: EmployeeJobInfoData{
				UserID:       101,
				DepartmentID: 1,
				OfficeID:     2,
				Active:       true,
			},
		},
		// 7. Record passport identification
		{
			Topic:  "employee_identification",
			Action: "create",
			Data: EmployeeIdentificationData{
				UserID:               101,
				Type:                 "PASSPORT",
				IdentificationNumber: "G1234567",
				CreatedAt:            "2024-01-15",
				UpdatedAt:            "2024-01-15",
			},
		},
		// 8. Deactivate Jane (deleted=true marks the record as inactive)
		{
			Topic:  "employee_bio",
			Action: "deactivated",
			Data: EmployeeBioData{
				UserID:    101,
				FirstName: "Jane",
				LastName:  "Doe-Smith",
				FullName:  "Jane Q Doe-Smith",
				Deleted:   true,
			},
		},
	}
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

const (
	topicWidth  = 28
	actionWidth = 14
)

func pad(s string, n int) string {
	if len(s) >= n {
		return s
	}
	return s + strings.Repeat(" ", n-len(s))
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

var validEvents = map[string]bool{
	"all":                     true,
	"employee_added":          true,
	"employee_bio":            true,
	"employee_job_info":       true,
	"employee_contact":        true,
	"employee_identification": true,
	"department":              true,
	"position":                true,
}

func main() {
	broker := flag.String("broker", "localhost:9092", "Kafka broker address (host:port)")
	event := flag.String("event", "all",
		`Topic to publish to; "all" publishes every scenario.
Valid values: all | employee_added | employee_bio | employee_job_info |
              employee_contact | employee_identification | department | position`)
	flag.Parse()

	if !validEvents[*event] {
		fmt.Fprintf(os.Stderr, "Error: unknown topic %q\n", *event)
		fmt.Fprintf(os.Stderr, "Valid values: all | employee_added | employee_bio | employee_job_info | employee_contact | employee_identification | department | position\n")
		os.Exit(1)
	}

	// Build a synchronous Sarama producer.
	cfg := sarama.NewConfig()
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Producer.Return.Successes = true

	producer, err := sarama.NewSyncProducer([]string{*broker}, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: cannot connect to Kafka broker at %s\n  %v\n\n", *broker, err)
		fmt.Fprintf(os.Stderr, "Start a local broker with Docker (KRaft mode, no ZooKeeper):\n\n")
		fmt.Fprintf(os.Stderr, "  docker run -d --name kafka -p 9092:9092 \\\n")
		fmt.Fprintf(os.Stderr, "    -e KAFKA_CFG_NODE_ID=0 \\\n")
		fmt.Fprintf(os.Stderr, "    -e KAFKA_CFG_PROCESS_ROLES=controller,broker \\\n")
		fmt.Fprintf(os.Stderr, "    -e KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \\\n")
		fmt.Fprintf(os.Stderr, "    -e KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \\\n")
		fmt.Fprintf(os.Stderr, "    -e KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=0@localhost:9093 \\\n")
		fmt.Fprintf(os.Stderr, "    -e KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER \\\n")
		fmt.Fprintf(os.Stderr, "    bitnami/kafka:latest\n")
		os.Exit(1)
	}
	defer producer.Close()

	scenarios := buildScenarios()
	published, failed := 0, 0

	for _, s := range scenarios {
		if *event != "all" && s.Topic != *event {
			continue
		}

		env := Envelope{Action: s.Action, Data: s.Data}
		payload, err := json.Marshal(env)
		if err != nil {
			fmt.Printf("✗  %s  action=%s  error=%v\n",
				pad(s.Topic, topicWidth),
				pad(s.Action, actionWidth),
				err)
			failed++
			continue
		}

		msg := &sarama.ProducerMessage{
			Topic: s.Topic,
			Value: sarama.StringEncoder(payload),
		}

		partition, offset, err := producer.SendMessage(msg)
		if err != nil {
			fmt.Printf("✗  %s  action=%s  error=%v\n",
				pad(s.Topic, topicWidth),
				pad(s.Action, actionWidth),
				err)
			failed++
		} else {
			fmt.Printf("✓  %s  action=%s  partition=%d  offset=%d\n",
				pad(s.Topic, topicWidth),
				pad(s.Action, actionWidth),
				partition, offset)
			published++
		}
	}

	fmt.Printf("\n%d published, %d failed\n", published, failed)
}
