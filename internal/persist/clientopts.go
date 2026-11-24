package persist

import (
	"net/url"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

const (
	defaultServerSelectionTimeout = 5 * time.Second
	defaultConnectTimeout         = 5 * time.Second
)

func ClientOptions(uri string) *options.ClientOptions {
	return options.Client().
		ApplyURI(uri).
		SetWriteConcern(DurableWriteConcern()).
		SetReadPreference(readpref.Primary()).
		SetReadConcern(readconcern.Majority()).
		SetServerSelectionTimeout(defaultServerSelectionTimeout).
		SetConnectTimeout(defaultConnectTimeout)
}

func URIHasReplicaSet(uri string) bool {
	parsed, err := url.Parse(uri)
	if err != nil {
		return false
	}

	return parsed.Query().Get("replicaSet") != ""
}

func SetNameFromHello(hello bson.M) (string, error) {
	name, ok := hello["setName"].(string)
	if !ok || name == "" {
		return "", ErrStandalone
	}

	return name, nil
}
