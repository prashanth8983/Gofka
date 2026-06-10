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
	var groupID string
	var rack string
	var tlsCA, tlsCert, tlsKey string
	var saslMechanism, saslUsername, saslPassword string

	flag.StringVar(&brokerAddr, "broker", "localhost:9092", "Broker address")
	flag.StringVar(&topic, "topic", "test-topic", "Topic to consume from")
	flag.StringVar(&groupID, "group", "test-group", "Consumer group ID")
	flag.StringVar(&rack, "rack", "", "Consumer rack: prefer fetching from an in-sync replica in this rack (fetch-from-follower)")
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

	// Create consumer. Partition assignment comes from the group coordinator —
	// the consumer fans out across every partition it is assigned. The
	// consumer inherits the cluster client's security config for its direct
	// partition-leader connections.
	config := &client.ConsumerConfig{
		GroupID:     groupID,
		Topic:       topic,
		AutoCommit:  true,
		Timeout:     30 * time.Second,
		BatchSize:   100,
		PollTimeout: 500 * time.Millisecond,
		// --rack enables KIP-392-style fetch-from-follower: partitions with
		// an in-sync replica in the same rack are read from that replica
		// instead of the leader (the leader is still used when it is the
		// only same-rack option or when no same-rack replica exists).
		ClientRack:           rack,
		PreferClosestReplica: rack != "",
	}

	consumer := client.NewConsumer(clusterClient, config)
	defer consumer.Close()

	if err := consumer.Subscribe(topic); err != nil {
		log.Fatalf("Failed to subscribe: %v", err)
	}

	fmt.Printf("Subscribed to topic '%s' in group '%s' (assigned partitions: %v)\n",
		topic, groupID, consumer.GetAssignedPartitions())

	for {
		records, err := consumer.Poll()
		if err != nil {
			log.Printf("Poll error: %v", err)
			time.Sleep(1 * time.Second)
			continue
		}

		for _, r := range records {
			fmt.Printf("[p=%d off=%d] %s\n", r.Partition, r.Offset, string(r.Value))
		}
	}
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
