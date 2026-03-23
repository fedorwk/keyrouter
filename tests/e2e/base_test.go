package e2e

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/fedorwk/keyrouter"
	"github.com/fedorwk/keyrouter/manager"
	"github.com/fedorwk/keyrouter/tests/e2e/common"
	"github.com/samber/mo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestSingleClients(t *testing.T) {
	logger := slog.Default()

	// Setup Kafka container
	kafkaCont, cleanup, err := common.SetupKafkaContainer(t)
	require.NoError(t, err)
	defer cleanup()
	kafkaSetUp := common.RetryBool(kafkaCont.IsRunning, 5, 1)
	require.True(t, kafkaSetUp)

	ctx := context.Background()
	brokers, err := kafkaCont.Brokers(ctx)
	require.NoError(t, err)

	baseClient, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	adminClient := kadm.NewClient(baseClient)

	// Creating test topics (Topics must be created before PartitionManager start)
	stringTopic := "test-string-topic"
	intTopic := "test-int-topic"
	ctx, cancel := defaultTimeoutContext()
	_, err = adminClient.CreateTopic(ctx, 24, 1, nil, stringTopic)
	cancel()
	require.NoError(t, err)
	ctx, cancel = defaultTimeoutContext()
	_, err = adminClient.CreateTopic(ctx, 24, 1, nil, intTopic)
	cancel()
	require.NoError(t, err)

	time.Sleep(time.Second) // temporary workaround: fails without a brief sleep

	// Setup Partition Manager
	partititonStore := manager.NewInMemoryPartitionStore()
	managerClient := manager.NewPartitionManagerFranz(baseClient, partititonStore)
	ctx, cancel = defaultTimeoutContext()
	err = managerClient.Start(ctx)
	require.NoError(t, err)

	// Setup ProducerClient
	producerClient1, err := keyrouter.NewProducerClient(&keyrouter.ProducerClientConfig{
		SeedBrokers: mo.Some(brokers),
		Logger:      mo.Some(logger),
	})

	// Setup ConsumerClient
	consumerClient1, err := keyrouter.NewConsumerClient(&keyrouter.ConsumerClientConfig{
		SeedBrokers:       mo.Some(brokers),
		Logger:            mo.Some(logger),
		PartitionResolver: managerClient,
		FetchMaxWait:      mo.Some(200 * time.Millisecond),
	})
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	err = consumerClient1.StartRecordFetch(ctx)
	require.NoError(t, err)
	defer consumerClient1.StopRecordFetch(ctx)

	// SETTING UP RESOLVERS FOR MESSAGE TYPES
	// Set message resolver for "string message"
	type stringMsg struct {
		Key string
		Val string
	}
	encString := func(s stringMsg) ([]byte, error) {
		return []byte(s.Val), nil
	}
	keyFuncString := func(s stringMsg) string {
		return s.Key
	}
	partResolverString := keyrouter.NewPartititonManagerCachedResolver(stringTopic, managerClient)
	msgResolverString := keyrouter.NewMessageResolver(encString, keyFuncString, partResolverString)

	// Set message resolver for "int message"
	type intMsg struct {
		Key string
		Val int
	}
	encInt := func(v intMsg) ([]byte, error) {
		return []byte(strconv.Itoa(v.Val)), nil
	}
	keyFuncInt := func(i intMsg) string {
		return i.Key
	}
	partResolverInt := keyrouter.NewPartititonManagerCachedResolver(intTopic, managerClient)
	msgResolverInt := keyrouter.NewMessageResolver(encInt, keyFuncInt, partResolverInt)

	// SETTING UP MESSAGE PRODUCERS
	stringProducer := keyrouter.NewTopicProducer(producerClient1, stringTopic, msgResolverString)
	intProducer := keyrouter.NewTopicProducer(producerClient1, intTopic, msgResolverInt)

	// PREPARING KEYS
	stringKeyA := "A"
	stringKeyB := "B"
	intKey1 := "intType1"
	intKey2 := "intType2"
	// register known keys
	ctx, cancel = defaultTimeoutContext()
	_, err = managerClient.RegisterKey(ctx, stringTopic, stringKeyA)
	require.NoError(t, err)
	_, err = managerClient.RegisterKey(ctx, stringTopic, stringKeyB)
	require.NoError(t, err)
	// Key C will be registered during the test

	_, err = managerClient.RegisterKey(ctx, intTopic, intKey1)
	require.NoError(t, err)
	_, err = managerClient.RegisterKey(ctx, intTopic, intKey2)
	require.NoError(t, err)
	cancel()

	// SETUP CONSUMERS
	decString := func(msg []byte) (string, error) {
		return string(msg), nil
	}
	decInt := func(msg []byte) (int, error) {
		return strconv.Atoi(string(msg))
	}
	ctx, cancel = defaultTimeoutContext()
	strKeyAConsumer, err := keyrouter.NewTopicKeyConsumer(ctx, consumerClient1, stringTopic, stringKeyA, decString)
	require.NoError(t, err)
	strKeyBConsumer, err := keyrouter.NewTopicKeyConsumer(ctx, consumerClient1, stringTopic, stringKeyB, decString)
	require.NoError(t, err)

	intKey1Consumer, err := keyrouter.NewTopicKeyConsumer(ctx, consumerClient1, intTopic, intKey1, decInt)
	require.NoError(t, err)
	intKey2Consumer, err := keyrouter.NewTopicKeyConsumer(ctx, consumerClient1, intTopic, intKey2, decInt)
	require.NoError(t, err)
	cancel()

	strReceivedKeyA := make(chan string, 10)
	strReceivedKeyB := make(chan string, 10)
	intReceivedKey1 := make(chan int, 10)
	intReceivedKey2 := make(chan int, 10)
	// Listen for records
	go func() {
		for range 10 {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			rec, err := strKeyAConsumer.Receive(ctx)
			require.NoError(t, err)
			strReceivedKeyA <- rec
			cancel()
		}
		close(strReceivedKeyA)
	}()
	go func() {
		for range 10 {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			rec, err := strKeyBConsumer.Receive(ctx)
			require.NoError(t, err)
			strReceivedKeyB <- rec
			cancel()
		}
		close(strReceivedKeyB)
	}()
	go func() {
		for range 10 {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			rec, err := intKey1Consumer.Receive(ctx)
			require.NoError(t, err)
			intReceivedKey1 <- rec
			cancel()
		}
		close(intReceivedKey1)
	}()
	go func() {
		for range 10 {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			rec, err := intKey2Consumer.Receive(ctx)
			require.NoError(t, err)
			intReceivedKey2 <- rec
			cancel()
		}
		close(intReceivedKey2)
	}()

	// Publish records
	go func() {
		for i := range 10 {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			err := stringProducer.Publish(ctx, stringMsg{
				Key: stringKeyA,
				Val: "keyA_Payload_" + strconv.Itoa(i+1),
			})
			require.NoError(t, err)
			cancel()
			time.Sleep(time.Millisecond * time.Duration(rand.IntN(200))) // for random producer publishing order
		}
	}()
	go func() {
		for i := range 10 {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			err := stringProducer.Publish(ctx, stringMsg{
				Key: stringKeyB,
				Val: "keyB_Payload_" + strconv.Itoa(i+1),
			})
			require.NoError(t, err)
			cancel()
			time.Sleep(time.Millisecond * time.Duration(rand.IntN(200))) // for random producer publishing order
		}
	}()
	go func() {
		for i := range 10 {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			err := intProducer.Publish(ctx, intMsg{
				Key: intKey1,
				Val: 10 + i,
			})
			require.NoError(t, err)
			cancel()
			time.Sleep(time.Millisecond * time.Duration(rand.IntN(200))) // for random producer publishing order
		}
	}()
	go func() {
		for i := range 10 {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			err := intProducer.Publish(ctx, intMsg{
				Key: intKey2,
				Val: 20 + i,
			})
			require.NoError(t, err)
			cancel()
			time.Sleep(time.Millisecond * time.Duration(rand.IntN(200))) // for random producer publishing order
		}
	}()

	// CHECK RESULTS
	for rec := range strReceivedKeyA {
		assert.True(t, strings.HasPrefix(rec, "keyA"))
		t.Logf("Received rec %+v from Key A string consumer", rec)
	}
	for rec := range strReceivedKeyB {
		assert.True(t, strings.HasPrefix(rec, "keyB"))
		t.Logf("Received rec %+v from Key B string consumer", rec)
	}
	for rec := range intReceivedKey1 {
		assert.True(t, rec/10 == 1)
		t.Logf("Received rec %d from Key 1 int consumer", rec)
	}
	for rec := range intReceivedKey2 {
		assert.True(t, rec/10 == 2)
		t.Logf("Received rec %d from Key 2 int consumer", rec)
	}

	// REMAINING TESTS
	// Add new key on the fly
	stringKeyC := "C"

	// Since the key is not registered yet, this should produce an error
	ctx, cancel = defaultTimeoutContext()
	strKeyCConsumer, err := keyrouter.NewTopicKeyConsumer(ctx, consumerClient1, stringTopic, stringKeyC, decString)
	cancel()
	require.Nil(t, strKeyCConsumer)
	require.ErrorIs(t, err, manager.ErrUnknownKey)

	ctx, cancel = defaultTimeoutContext()
	_, err = managerClient.RegisterKey(ctx, stringTopic, stringKeyC)
	cancel()
	require.NoError(t, err)
	// must succeed after registration
	ctx, cancel = defaultTimeoutContext()
	strKeyCConsumer, err = keyrouter.NewTopicKeyConsumer(ctx, consumerClient1, stringTopic, stringKeyC, decString)
	cancel()
	require.NoError(t, err)

	ctx, cancel = defaultTimeoutContext()
	err = stringProducer.Publish(ctx, stringMsg{
		Key: stringKeyC,
		Val: "keyC_Payload",
	})
	cancel()
	require.NoError(t, err)

	ctx, cancel = defaultTimeoutContext()
	val, err := strKeyCConsumer.Receive(ctx)
	cancel()
	require.NoError(t, err)
	require.Equal(t, "keyC_Payload", val)
}

func defaultTimeoutContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), time.Second*5)
}
