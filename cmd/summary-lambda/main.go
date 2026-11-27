// Package main builds the daily lab summary when an archive object is created.
package main

import (
	"context"
	"fmt"
	"os"

	"github.com/aws/aws-lambda-go/lambda"

	"github.com/narditech/market-events-go/internal/archive"
	"github.com/narditech/market-events-go/internal/summary"
)

func main() {
	ctx := context.Background()
	region := os.Getenv("AWS_REGION")
	if region == "" {
		region = "us-east-1"
	}
	endpoint := os.Getenv("S3_ENDPOINT")
	if endpoint == "" {
		endpoint = os.Getenv("AWS_ENDPOINT_URL")
	}
	client, err := archive.NewClient(ctx, archive.ClientConfig{
		Region:    region,
		Endpoint:  endpoint,
		AccessKey: os.Getenv("AWS_ACCESS_KEY_ID"),
		SecretKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "s3 client: %v\n", err)
		os.Exit(1)
	}
	lambda.Start(&summary.Handler{Store: summary.NewS3Store(client)})
}
