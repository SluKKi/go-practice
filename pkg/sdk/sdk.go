package sdk

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

const defaultPollInterval = 500 * time.Millisecond

type Publisher struct {
	brokerURL  string
	httpClient *http.Client
}

func NewPublisher(brokerURL string) *Publisher {
	return &Publisher{
		brokerURL: stringsTrimRightSlash(brokerURL),
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

func (p *Publisher) Publish(topic, message string) error {
	endpoint := fmt.Sprintf("%s/publish?topic=%s", p.brokerURL, url.QueryEscape(topic))
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewBufferString(message))
	if err != nil {
		return fmt.Errorf("create publish request: %w", err)
	}
	req.Header.Set("Content-Type", "text/plain")

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("publish request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("publish failed: status=%d body=%s", resp.StatusCode, string(body))
	}
	return nil
}

type Consumer struct {
	brokerURL    string
	managerURL   string
	groupID      string
	httpClient   *http.Client
	pollInterval time.Duration
	consumeLimit int
}

func NewConsumer(brokerURL, managerURL, groupID string) *Consumer {
	return &Consumer{
		brokerURL:    stringsTrimRightSlash(brokerURL),
		managerURL:   stringsTrimRightSlash(managerURL),
		groupID:      groupID,
		pollInterval: defaultPollInterval,
		consumeLimit: 1,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

func (c *Consumer) Subscribe(topic string, handler func(msg string) bool) error {
	for {
		offset, err := c.getOffset(topic)
		if err != nil {
			return fmt.Errorf("get offset: %w", err)
		}

		for {
			messages, err := c.consume(topic, offset, c.consumeLimit)
			if err != nil {
				return fmt.Errorf("consume at offset %d: %w", offset, err)
			}
			if len(messages) == 0 {
				time.Sleep(c.pollInterval)
				continue
			}

			if handler(messages[0]) {
				if err := c.commitOffset(topic, offset+1); err != nil {
					return fmt.Errorf("commit offset %d: %w", offset+1, err)
				}
				break
			}

			time.Sleep(c.pollInterval)
		}
	}
}

func (c *Consumer) getOffset(topic string) (int, error) {
	body, err := json.Marshal(map[string]string{
		"topic": topic,
		"group": c.groupID,
	})
	if err != nil {
		return 0, err
	}

	resp, err := c.httpClient.Post(c.managerURL+"/offset/get", "application/json", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		return 0, fmt.Errorf("status=%d body=%s", resp.StatusCode, string(raw))
	}

	var result struct {
		Offset int `json:"offset"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return 0, err
	}
	return result.Offset, nil
}

func (c *Consumer) commitOffset(topic string, offset int) error {
	body, err := json.Marshal(map[string]any{
		"topic":  topic,
		"group":  c.groupID,
		"offset": offset,
	})
	if err != nil {
		return err
	}

	resp, err := c.httpClient.Post(c.managerURL+"/offset/commit", "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("status=%d body=%s", resp.StatusCode, string(raw))
	}
	return nil
}

func (c *Consumer) consume(topic string, offset, limit int) ([]string, error) {
	endpoint := fmt.Sprintf(
		"%s/consume?topic=%s&offset=%s&limit=%s",
		c.brokerURL,
		url.QueryEscape(topic),
		strconv.Itoa(offset),
		strconv.Itoa(limit),
	)

	resp, err := c.httpClient.Get(endpoint)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("status=%d body=%s", resp.StatusCode, string(raw))
	}

	var result struct {
		Messages []string `json:"messages"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	return result.Messages, nil
}

func stringsTrimRightSlash(s string) string {
	for len(s) > 0 && s[len(s)-1] == '/' {
		s = s[:len(s)-1]
	}
	return s
}
