# Onion URL Crawler

A multi-threaded onion service crawler with in-memory storage and web interface.

## Features

- 10-thread parallel onion URL crawler
- In-memory storage (no external database dependencies)
- RESTful API for URL management
- Web interface with search functionality
- Content extraction and status code tracking
- Random onion address generation with deduplication
- Simultaneous crawling and web serving (use `all` command)

## Installation

```bash
go build -o onion-crawler.exe main.go
```

## Usage

### Start crawler and web server simultaneously

```bash
./onion-crawler.exe all 8080
```

This will:
- Start the web server on port 8080
- Start crawling random onion addresses
- Generate 10 random URLs per second
- Deduplicate URLs to avoid checking the same address twice

### Seed the database with sample URLs

```bash
./onion-crawler.exe seed
```

### Run the crawler only

```bash
./onion-crawler.exe crawl
```

### Start the web server only

```bash
./onion-crawler.exe web 8080
```

### Web Interface

Open your browser to `http://localhost:8080` to view:

- List of all discovered onion URLs
- Search functionality
- Status code badges
- Pagination controls

## API Endpoints

### GET /api/urls

Returns paginated list of URLs.

Query parameters:
- `limit` - Number of results (default: 50)
- `offset` - Pagination offset (default: 0)

### GET /api/search

Search URLs by URL or content.

Query parameters:
- `q` - Search query (required)
- `limit` - Number of results (default: 50)
- `offset` - Pagination offset (default: 0)

### GET /api/count

Returns total count of URLs in database.

## Configuration

The crawler is configured with:

- 10 worker threads
- 15 second timeout per URL
- Content length limit: 10KB
- Random URL generation with deduplication

## Notes

- The random URL generator creates valid-looking onion addresses but most will fail to resolve since they don't exist
- The `all` command runs both crawler and web server concurrently
- URLs are deduplicated to avoid checking the same address multiple times
- To use the onion crawler, you need Tor running locally on port 9050