package main

import (
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/valyala/fasthttp"
)

var (
	torClient      *fasthttp.Client
	torProxyConfig struct {
		proxyAddr string
		connected bool
		mu        sync.RWMutex
	}
)

func init() {
	torClient = &fasthttp.Client{
		Name:           "onion-crawler/1.0",
		ReadTimeout:    30 * time.Second,
		WriteTimeout:   30 * time.Second,
		MaxIdleConnDuration: 10 * time.Minute,
	}
}

func dialTor(addr string) (net.Conn, error) {
	torProxyConfig.mu.RLock()
	proxyAddr := torProxyConfig.proxyAddr
	torProxyConfig.mu.RUnlock()
	
	if proxyAddr == "" {
		proxyAddr = "127.0.0.1:9050"
	}
	
	conn, err := net.DialTimeout("tcp", proxyAddr, 30*time.Second)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to Tor SOCKS5 proxy at %s: %v", proxyAddr, err)
	}
	
	proxyTarget := addr
	if idx := strings.LastIndex(addr, ":"); idx != -1 {
		proxyTarget = addr[:idx+1] + "0.0.0.0" + addr[idx+1:]
	}
	
	commands := []byte{
		0x05, 
		0x01, 
		0x00, 
		0x03, 
		byte(len(proxyTarget)), 
	}
	commands = append(commands, []byte(proxyTarget)...)
	commands = append(commands, 0x00, 0x00)
	
	_, err = conn.Write(commands)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("failed to send SOCKS5 request: %v", err)
	}
	
	response := make([]byte, 4)
	_, err = io.ReadFull(conn, response)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("failed to read SOCKS5 response: %v", err)
	}
	
	if response[0] != 0x05 || response[1] != 0x00 {
		conn.Close()
		return nil, fmt.Errorf("SOCKS5 connection failed")
	}
	
	return tls.Client(conn, &tls.Config{
		InsecureSkipVerify: true,
		MinVersion:         tls.VersionTLS12,
	}), nil
}

const (
	numWorkers    = 10
	searchTimeout = 15 * time.Second
)

type OnionURL struct {
	ID         int64     `json:"id"`
	URL        string    `json:"url"`
	Content    string    `json:"content"`
	StatusCode int       `json:"status_code"`
	FoundAt    time.Time `json:"found_at"`
	CheckedAt  *time.Time `json:"checked_at"`
}

type DBStore struct {
	urls []OnionURL
	mu   sync.RWMutex
}

func NewDBStore(dbPath string) (*DBStore, error) {
	return &DBStore{
		urls: make([]OnionURL, 0),
	}, nil
}

func (s *DBStore) Close() error {
	return nil
}

func (s *DBStore) InsertURL(url string, content string, statusCode int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()

	for i, u := range s.urls {
		if u.URL == url {
			s.urls[i].Content = content
			s.urls[i].StatusCode = statusCode
			s.urls[i].CheckedAt = &now
			return nil
		}
	}

	s.urls = append(s.urls, OnionURL{
		URL:        url,
		Content:    content,
		StatusCode: statusCode,
		FoundAt:    now,
		CheckedAt:  &now,
	})
	return nil
}

func (s *DBStore) HasURL(url string) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, u := range s.urls {
		if u.URL == url {
			return true, nil
		}
	}
	return false, nil
}

func (s *DBStore) GetURLs(limit, offset int) ([]OnionURL, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	start := offset
	if start > len(s.urls) {
		start = len(s.urls)
	}

	end := start + limit
	if end > len(s.urls) {
		end = len(s.urls)
	}

	result := make([]OnionURL, end-start)
	copy(result, s.urls[start:end])
	return result, nil
}

func (s *DBStore) SearchURLs(query string, limit, offset int) ([]OnionURL, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var results []OnionURL
	query = strings.ToLower(query)

	for _, u := range s.urls {
		if strings.Contains(strings.ToLower(u.URL), query) || strings.Contains(strings.ToLower(u.Content), query) {
			results = append(results, u)
		}
	}

	start := offset
	if start > len(results) {
		start = len(results)
	}

	end := start + limit
	if end > len(results) {
		end = len(results)
	}

	return results[start:end], nil
}

func (s *DBStore) Count() (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.urls), nil
}

func generateRandomOnionAddress() string {
	b := make([]byte, 16)
	rand.Read(b)
	hex := fmt.Sprintf("%x", b)
	return fmt.Sprintf("http://%s.onion", hex)
}

func checkOnionURL(url string) (content string, statusCode int, err error) {
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)

	req.SetRequestURI(url)
	req.Header.SetMethod("GET")
	req.Header.Set("User-Agent", "Mozilla/5.0 (onion-crawler/1.0)")
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
	req.Header.Set("Accept-Language", "en-US,en;q=0.5")
	req.Header.Set("Connection", "close")

	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(resp)

	torClient.Dial = dialTor

	err = torClient.DoTimeout(req, resp, searchTimeout)
	if err != nil {
		return "", 0, err
	}

	statusCode = resp.StatusCode()
	body := resp.Body()

	if statusCode == 200 {
		content = string(body)
		if len(content) > 10000 {
			content = content[:10000]
		}
	}

	return content, statusCode, nil
}

type Crawler struct {
	store       *DBStore
	workChan    chan string
	seenURLs    map[string]bool
	seenMu      sync.RWMutex
	wg          sync.WaitGroup
	running     bool
}

func NewCrawler(store *DBStore) *Crawler {
	return &Crawler{
		store:    store,
		workChan: make(chan string, 1000),
		seenURLs: make(map[string]bool),
	}
}

func (c *Crawler) Start() error {
	log.Println("Verifying Tor connection...")
	
	testAddr := "facebookcorewwwi.onion:80"
	conn, err := dialTor(testAddr)
	if err != nil {
		return fmt.Errorf("failed to connect to Tor network: %v", err)
	}
	conn.Close()
	
torProxyConfig.mu.Lock()
		torProxyConfig.proxyAddr = "127.0.0.1:9050"
		torProxyConfig.mu.Unlock()
	
	log.Println("Successfully connected to Tor network")
	
	c.running = true
	for i := 0; i < numWorkers; i++ {
		c.wg.Add(1)
		go c.worker(i)
	}
	return nil
}

func (c *Crawler) worker(id int) {
	defer c.wg.Done()
	for url := range c.workChan {
		if !c.isSeen(url) {
			c.markSeen(url)
			crawlURL(url, c.store)
		}
	}
}

func (c *Crawler) Stop() {
	close(c.workChan)
	c.wg.Wait()
	c.running = false
}

func (c *Crawler) AddURL(url string) {
	if !c.isSeen(url) {
		c.workChan <- url
	}
}

func (c *Crawler) isSeen(url string) bool {
	c.seenMu.RLock()
	defer c.seenMu.RUnlock()
	return c.seenURLs[url]
}

func (c *Crawler) markSeen(url string) {
	c.seenMu.Lock()
	defer c.seenMu.Unlock()
	c.seenURLs[url] = true
}

func crawlURL(url string, store *DBStore) {
	content, statusCode, err := checkOnionURL(url)
	if err != nil {
		log.Printf("Error checking %s: %v", url, err)
		return
	}

	err = store.InsertURL(url, content, statusCode)
	if err != nil {
		log.Printf("Error storing %s: %v", url, err)
		return
	}

	log.Printf("Found: %s (status: %d)", url, statusCode)
}

func generateSampleOnionURLs() []string {
	var urls []string
	baseURLs := []string{
		"http://facebookcorewwwi.onion",
		"http://check.torproject.org",
	}

	for _, base := range baseURLs {
		for i := 1; i <= 10; i++ {
			url := fmt.Sprintf("%s/path%d", base, i)
			urls = append(urls, url)
		}
	}
	return urls
}

func startWebServer(store *DBStore, port string) {
	handler := func(ctx *fasthttp.RequestCtx) {
		path := string(ctx.Path())

		if path == "/api/urls" {
			limit := 50
			offset := 0
			if v := ctx.QueryArgs().Peek("limit"); len(v) > 0 {
				fmt.Sscanf(string(v), "%d", &limit)
			}
			if v := ctx.QueryArgs().Peek("offset"); len(v) > 0 {
				fmt.Sscanf(string(v), "%d", &offset)
			}

			urls, err := store.GetURLs(limit, offset)
			if err != nil {
				ctx.SetStatusCode(http.StatusInternalServerError)
				ctx.SetContentType("application/json")
				ctx.Write([]byte(`{"error": "Failed to fetch URLs"}`))
				return
			}

			data, _ := json.Marshal(urls)
			ctx.SetStatusCode(http.StatusOK)
			ctx.SetContentType("application/json")
			ctx.Write(data)
			return
		}

		if path == "/api/search" {
			query := string(ctx.QueryArgs().Peek("q"))
			limit := 50
			offset := 0

			if v := ctx.QueryArgs().Peek("limit"); len(v) > 0 {
				fmt.Sscanf(string(v), "%d", &limit)
			}
			if v := ctx.QueryArgs().Peek("offset"); len(v) > 0 {
				fmt.Sscanf(string(v), "%d", &offset)
			}

			if query == "" {
				ctx.SetStatusCode(http.StatusBadRequest)
				ctx.SetContentType("application/json")
				ctx.Write([]byte(`{"error": "Query parameter 'q' is required"}`))
				return
			}

			urls, err := store.SearchURLs(query, limit, offset)
			if err != nil {
				ctx.SetStatusCode(http.StatusInternalServerError)
				ctx.SetContentType("application/json")
				ctx.Write([]byte(`{"error": "Failed to search URLs"}`))
				return
			}

			data, _ := json.Marshal(urls)
			ctx.SetStatusCode(http.StatusOK)
			ctx.SetContentType("application/json")
			ctx.Write(data)
			return
		}

		if path == "/api/count" {
			count, err := store.Count()
			if err != nil {
				ctx.SetStatusCode(http.StatusInternalServerError)
				ctx.SetContentType("application/json")
				ctx.Write([]byte(`{"error": "Failed to count URLs"}`))
				return
			}
			ctx.SetStatusCode(http.StatusOK)
			ctx.SetContentType("application/json")
			ctx.Write([]byte(fmt.Sprintf(`{"count": %d}`, count)))
			return
		}

		if strings.HasPrefix(path, "/static/") {
			fasthttp.ServeFile(ctx, "./index.html")
			return
		}

		if path == "/" || path == "/index.html" {
			fasthttp.ServeFile(ctx, "./index.html")
			return
		}

		fasthttp.ServeFile(ctx, "./"+string(path))
	}

	server := &fasthttp.Server{
		Name:           "onion-crawler-web",
		Handler:        handler,
		ReadTimeout:    10 * time.Second,
		WriteTimeout:   10 * time.Second,
		MaxConnsPerIP:  100,
		MaxRequestBodySize: 1024 * 1024,
	}

	log.Printf("Web server starting on port %s", port)
	if err := server.ListenAndServe(fmt.Sprintf(":%s", port)); err != nil {
		log.Fatalf("Web server error: %v", err)
	}
}

func main() {
	if len(os.Args) < 2 {
		log.Fatal("Usage: go run main.go [crawl|web|seed|all]")
	}

	store, err := NewDBStore("onion_urls.db")
	if err != nil {
		log.Fatalf("Failed to initialize database: %v", err)
	}
	defer store.Close()

	command := os.Args[1]

	switch command {
	case "crawl":
crawler := NewCrawler(store)
	if err := crawler.Start(); err != nil {
		log.Fatalf("Failed to start crawler: %v", err)
	}

	urls := generateSampleOnionURLs()
	log.Printf("Starting crawl of %d URLs with %d workers...", len(urls), numWorkers)

		for _, url := range urls {
			crawler.AddURL(url)
		}

		crawler.Stop()
		log.Println("Crawl complete")

	case "web":
		port := "8080"
		if len(os.Args) > 2 {
			port = os.Args[2]
		}

		handler := func(ctx *fasthttp.RequestCtx) {
			path := string(ctx.Path())

			if path == "/api/urls" {
				limit := 50
				offset := 0
				if v := ctx.QueryArgs().Peek("limit"); len(v) > 0 {
					fmt.Sscanf(string(v), "%d", &limit)
				}
				if v := ctx.QueryArgs().Peek("offset"); len(v) > 0 {
					fmt.Sscanf(string(v), "%d", &offset)
				}

				urls, err := store.GetURLs(limit, offset)
				if err != nil {
					ctx.SetStatusCode(http.StatusInternalServerError)
					ctx.SetContentType("application/json")
					ctx.Write([]byte(`{"error": "Failed to fetch URLs"}`))
					return
				}

				data, _ := json.Marshal(urls)
				ctx.SetStatusCode(http.StatusOK)
				ctx.SetContentType("application/json")
				ctx.Write(data)
				return
			}

			if path == "/api/search" {
				query := string(ctx.QueryArgs().Peek("q"))
				limit := 50
				offset := 0

				if v := ctx.QueryArgs().Peek("limit"); len(v) > 0 {
					fmt.Sscanf(string(v), "%d", &limit)
				}
				if v := ctx.QueryArgs().Peek("offset"); len(v) > 0 {
					fmt.Sscanf(string(v), "%d", &offset)
				}

				if query == "" {
					ctx.SetStatusCode(http.StatusBadRequest)
					ctx.SetContentType("application/json")
					ctx.Write([]byte(`{"error": "Query parameter 'q' is required"}`))
					return
				}

				urls, err := store.SearchURLs(query, limit, offset)
				if err != nil {
					ctx.SetStatusCode(http.StatusInternalServerError)
					ctx.SetContentType("application/json")
					ctx.Write([]byte(`{"error": "Failed to search URLs"}`))
					return
				}

				data, _ := json.Marshal(urls)
				ctx.SetStatusCode(http.StatusOK)
				ctx.SetContentType("application/json")
				ctx.Write(data)
				return
			}

			if path == "/api/count" {
				count, err := store.Count()
				if err != nil {
					ctx.SetStatusCode(http.StatusInternalServerError)
					ctx.SetContentType("application/json")
					ctx.Write([]byte(`{"error": "Failed to count URLs"}`))
					return
				}
				ctx.SetStatusCode(http.StatusOK)
				ctx.SetContentType("application/json")
				ctx.Write([]byte(fmt.Sprintf(`{"count": %d}`, count)))
				return
			}

			if strings.HasPrefix(path, "/static/") {
				fasthttp.ServeFile(ctx, "./index.html")
				return
			}

			if path == "/" || path == "/index.html" {
				fasthttp.ServeFile(ctx, "./index.html")
				return
			}

			fasthttp.ServeFile(ctx, "./"+string(path))
		}

		server := &fasthttp.Server{
			Name:           "onion-crawler-web",
			Handler:        handler,
			ReadTimeout:    10 * time.Second,
			WriteTimeout:   10 * time.Second,
			MaxConnsPerIP:  100,
			MaxRequestBodySize: 1024 * 1024,
		}

		log.Printf("Web server starting on port %s", port)
		if err := server.ListenAndServe(fmt.Sprintf(":%s", port)); err != nil {
			log.Fatalf("Web server error: %v", err)
		}

	case "seed":
		urls := generateSampleOnionURLs()
		log.Printf("Seeding database with %d sample URLs...", len(urls))

		for _, url := range urls {
			crawlURL(url, store)
		}

		log.Println("Seed complete")

	case "all":
		crawler := NewCrawler(store)
		port := "8080"

		log.Println("Starting crawler and web server simultaneously...")

		go func() {
			handler := func(ctx *fasthttp.RequestCtx) {
				path := string(ctx.Path())

				if path == "/api/urls" {
					limit := 50
					offset := 0
					if v := ctx.QueryArgs().Peek("limit"); len(v) > 0 {
						fmt.Sscanf(string(v), "%d", &limit)
					}
					if v := ctx.QueryArgs().Peek("offset"); len(v) > 0 {
						fmt.Sscanf(string(v), "%d", &offset)
					}

					urls, err := store.GetURLs(limit, offset)
					if err != nil {
						ctx.SetStatusCode(http.StatusInternalServerError)
						ctx.SetContentType("application/json")
						ctx.Write([]byte(`{"error": "Failed to fetch URLs"}`))
						return
					}

					data, _ := json.Marshal(urls)
					ctx.SetStatusCode(http.StatusOK)
					ctx.SetContentType("application/json")
					ctx.Write(data)
					return
				}

				if path == "/api/search" {
					query := string(ctx.QueryArgs().Peek("q"))
					limit := 50
					offset := 0

					if v := ctx.QueryArgs().Peek("limit"); len(v) > 0 {
						fmt.Sscanf(string(v), "%d", &limit)
					}
					if v := ctx.QueryArgs().Peek("offset"); len(v) > 0 {
						fmt.Sscanf(string(v), "%d", &offset)
					}

					if query == "" {
						ctx.SetStatusCode(http.StatusBadRequest)
						ctx.SetContentType("application/json")
						ctx.Write([]byte(`{"error": "Query parameter 'q' is required"}`))
						return
					}

					urls, err := store.SearchURLs(query, limit, offset)
					if err != nil {
						ctx.SetStatusCode(http.StatusInternalServerError)
						ctx.SetContentType("application/json")
						ctx.Write([]byte(`{"error": "Failed to search URLs"}`))
						return
					}

					data, _ := json.Marshal(urls)
					ctx.SetStatusCode(http.StatusOK)
					ctx.SetContentType("application/json")
					ctx.Write(data)
					return
				}

				if path == "/api/count" {
					count, err := store.Count()
					if err != nil {
						ctx.SetStatusCode(http.StatusInternalServerError)
						ctx.SetContentType("application/json")
						ctx.Write([]byte(`{"error": "Failed to count URLs"}`))
						return
					}
					ctx.SetStatusCode(http.StatusOK)
					ctx.SetContentType("application/json")
					ctx.Write([]byte(fmt.Sprintf(`{"count": %d}`, count)))
					return
				}

				if strings.HasPrefix(path, "/static/") {
					fasthttp.ServeFile(ctx, "./index.html")
					return
				}

				if path == "/" || path == "/index.html" {
					fasthttp.ServeFile(ctx, "./index.html")
					return
				}

				fasthttp.ServeFile(ctx, "./"+string(path))
			}

			server := &fasthttp.Server{
				Name:           "onion-crawler-web",
				Handler:        handler,
				ReadTimeout:    10 * time.Second,
				WriteTimeout:   10 * time.Second,
				MaxConnsPerIP:  100,
				MaxRequestBodySize: 1024 * 1024,
			}

			log.Printf("Web server starting on port %s", port)
			if err := server.ListenAndServe(fmt.Sprintf(":%s", port)); err != nil {
				log.Fatalf("Web server error: %v", err)
			}
		}()

		if err := crawler.Start(); err != nil {
			log.Fatalf("Failed to start crawler: %v", err)
		}

		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				for i := 0; i < 10; i++ {
					url := generateRandomOnionAddress()
					crawler.AddURL(url)
				}
			}
		}

	default:
		log.Fatalf("Unknown command: %s. Use 'crawl', 'web', 'seed', or 'all'", command)
	}
}
