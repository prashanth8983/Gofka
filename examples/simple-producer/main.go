package main

import (
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/prashanth8983/gofka/pkg/client"
)

func main() {
	var brokerAddr string
	var topic string
	var message string
	var tlsCA, tlsCert, tlsKey string
	var saslMechanism, saslUsername, saslPassword string

	flag.StringVar(&brokerAddr, "broker", "localhost:9092", "Broker address")
	flag.StringVar(&topic, "topic", "test-topic", "Topic to produce to")
	flag.StringVar(&message, "message", "Hello, Gofka!", "Message to send")
	flag.StringVar(&tlsCA, "tls.ca", "", "Path to CA certificate PEM for verifying the broker (enables TLS)")
	flag.StringVar(&tlsCert, "tls.cert", "", "Path to client certificate PEM (mutual TLS)")
	flag.StringVar(&tlsKey, "tls.key", "", "Path to client key PEM (mutual TLS)")
	flag.StringVar(&saslMechanism, "sasl.mechanism", "", "SASL mechanism: PLAIN or SCRAM-SHA-256 (empty = no auth)")
	flag.StringVar(&saslUsername, "sasl.username", "", "SASL username")
	flag.StringVar(&saslPassword, "sasl.password", "", "SASL password")
	flag.Parse()

	sec, err := buildSecurityConfig(tlsCA, tlsCert, tlsKey, saslMechanism, saslUsername, saslPassword)
	if err != nil {
		log.Fatalf("Invalid security configuration: %v", err)
	}

	// Create cluster client
	clusterClient := client.NewClusterClientWithSecurity(brokerAddr, 30*time.Second, sec)
	defer clusterClient.Close()

	// Create producer (inherits the cluster client's security config for its
	// direct partition-leader connections)
	config := &client.ProducerConfig{
		Acks:        1,
		Timeout:     30 * time.Second,
		Retries:     3,
		Compression: "none",
	}

	producer := client.NewProducer(clusterClient, config)
	defer producer.Close()

	fmt.Printf("Producing to broker at %s\n", brokerAddr)

	// Produce message
	offset, err := producer.Produce(topic, []byte(message))
	if err != nil {
		log.Fatalf("Failed to produce message: %v", err)
	}

	fmt.Printf("Successfully sent message to topic '%s' at offset %d: %s\n", topic, offset, message)
}

// buildSecurityConfig assembles a client.SecurityConfig from the TLS/SASL
// flags. All flags empty returns nil (plain TCP, no authentication).
func buildSecurityConfig(tlsCA, tlsCert, tlsKey, mechanism, username, password string) (*client.SecurityConfig, error) {
	if tlsCA == "" && tlsCert == "" && tlsKey == "" && mechanism == "" && username == "" {
		return nil, nil
	}
	if mechanism == "" && username != "" {
		mechanism = "PLAIN"
	}
	sec := &client.SecurityConfig{
		Mechanism: mechanism,
		Username:  username,
		Password:  password,
	}
	if tlsCA != "" || tlsCert != "" || tlsKey != "" {
		tlsConfig, err := client.TLSFromFiles(tlsCA, tlsCert, tlsKey)
		if err != nil {
			return nil, err
		}
		sec.TLS = tlsConfig
	}
	return sec, nil
}
