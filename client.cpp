#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <errno.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <netinet/ip.h>
#include <assert.h>
#include <string>
#include <vector>
#include <netdb.h>

static void msg(const char *msg){
	fprintf(stderr, "%s\n", msg);
}


static void die(const char *msg) {
	int err = errno;
	fprintf(stderr, "[%d] %s\n", err, msg);
	exit(1);
}

static int32_t read_full(int fd, char *buf, size_t n) {
	while (n>0) {
		ssize_t rv = read(fd, buf, n);
		if (rv <= 0) {
			return -1;
		}
		assert((size_t)rv <= n);
		n -= (size_t)rv;
		buf += rv;
	}
	return 0;
}

static int32_t write_all(int fd, const char *buf, size_t n) {
	while (n > 0) {
		ssize_t rv = write(fd, buf, n);
		if (rv <= 0) {
			return -1;    //error
		}
		assert((size_t)rv <= n);
		n -= (size_t)rv;
		buf += rv;
	}
	return 0;
}

const size_t k_max_msg = 32 << 20;      // matches the server limit

static int32_t send_req(int fd, const std::vector<std::string> &cmd) {
	uint32_t len = 4;
	for (const std::string &s : cmd) {
		len += 4 + s.size();
	}
	if (len > k_max_msg) {
		return -1;
	}

	std::vector<char> wbuf(4 + (size_t)len);
	memcpy(&wbuf[0], &len, 4);
	uint32_t n = (uint32_t)cmd.size();
	memcpy(&wbuf[4], &n, 4);
	size_t cur = 8;
	for (const std::string &s : cmd) {
		uint32_t p = (uint32_t)s.size();
		memcpy(&wbuf[cur], &p, 4);
		memcpy(&wbuf[cur + 4], s.data(), s.size());
		cur += 4 + s.size();
	}
	return write_all(fd, wbuf.data(), 4 + (size_t)len);
}

enum {
    TAG_NIL = 0,    // nil
    TAG_ERR = 1,    // error code + msg
    TAG_STR = 2,    // string
    TAG_INT = 3,    // int64
    TAG_DBL = 4,    // double
    TAG_ARR = 5,    // array
};

static int32_t print_response(const uint8_t *data, size_t size, bool &has_error) {
  if (size < 1) {
    msg("bad response");
    return -1;
  }
  switch (data[0]) {
    case TAG_NIL:
      printf("(nil)\n");
      return 1;
    case TAG_ERR:
      if (size < 1 + 8) {
        msg("bad response");
        return -1;
      }
      {
        int32_t code = 0;
        uint32_t len = 0;
        memcpy(&code, &data[1], 4);
        memcpy(&len, &data[1 + 4], 4);
        if (size < 1 + 8 + len) {
          msg("bad response");
          return -1;
        }
        has_error = true;
        printf("(err) %d %.*s\n", code, len, &data[1 + 8]);
        return 1 + 8 + len;
      }
    case TAG_STR:
      if (size < 1 + 4) {
        msg("bad response");
        return -1;
      }
      {
        uint32_t len = 0;
        memcpy(&len, &data[1], 4);
        if (size < 1 + 4 + len) {
          msg("bad response");
          return -1;
        }
        printf("(str) %.*s\n", len, &data[1 + 4]);
        return 1 + 4 + len;
      }
    case TAG_INT:
      if (size < 1 + 8) {
        msg("bad response");
        return -1;
      }
      {
        int64_t val = 0;
        memcpy(&val, &data[1], 8);
        printf("(int) %ld\n", val);
        return 1 + 8;
      }
    case TAG_DBL:
      if (size < 1 + 8) {
        msg("bad response");
        return -1;
      }
      {
        double val = 0;
        memcpy(&val, &data[1], 8);
        printf("(dbl) %g\n", val);
        return 1 + 8;
      }
    case TAG_ARR:
      if (size < 1 + 4) {
        msg("bad response");
        return -1;
      }
      {
        uint32_t len = 0;
        memcpy(&len, &data[1], 4);
        printf("(arr) len=%u\n", len);
        size_t arr_bytes = 1 + 4;
        for (uint32_t i = 0; i < len; ++i) {
          int32_t rv = print_response(&data[arr_bytes], size - arr_bytes, has_error);
          if (rv < 0) {
            return rv;
          }
          arr_bytes += (size_t)rv;
        }
        printf("(arr) end\n");
        return (int32_t)arr_bytes;
      }
    default:
      msg("bad response");
      return -1;
  }
}

static int32_t read_res(int fd) {
  
  // 4 bytes header
	std::vector<char> rbuf(4);
	errno = 0;
	int32_t err = read_full(fd, rbuf.data(), 4);
	if (err) {
		if (errno == 0) {
			msg("EOF");
		} else {
			msg("read() error");
		}
		return err;
	}

	uint32_t len = 0;
	memcpy(&len, rbuf.data(), 4);
	if (len > k_max_msg) {
		msg("too long");
		return -1;
	}

	// the reply body
	rbuf.resize(4 + (size_t)len);
	err = read_full(fd, rbuf.data() + 4, len);
	if (err) {
		msg("read() error");
		return err;
	}

	// print the result
  bool has_error = false;
  int32_t rv = print_response((uint8_t *)rbuf.data() + 4, len, has_error);
  if (rv > 0 && (uint32_t)rv != len) {
    msg("bad response");
    rv = -1;
  }
  return rv > 0 && !has_error ? 0 : -1;
}


int main(int argc, char **argv) {
	int fd = socket(AF_INET, SOCK_STREAM, 0);
	if (fd<0) {
		die("socket()");
	}

	// FLUX_HOST / FLUX_PORT select the server (defaults: 127.0.0.1:1234)
	const char *host = getenv("FLUX_HOST");
	const char *port_s = getenv("FLUX_PORT");
	int port = port_s ? atoi(port_s) : 1234;
	struct sockaddr_in addr = {};
	addr.sin_family = AF_INET;
	addr.sin_port = htons((uint16_t)port);
	addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);    // 127.0.0.1
	if (host) {
		struct addrinfo hints = {}, *res = NULL;
		hints.ai_family = AF_INET;
		hints.ai_socktype = SOCK_STREAM;
		if (getaddrinfo(host, NULL, &hints, &res) != 0 || !res) {
			die("getaddrinfo");
		}
		addr.sin_addr = ((struct sockaddr_in *)res->ai_addr)->sin_addr;
		freeaddrinfo(res);
	}
	int rv = connect(fd, (const struct sockaddr *)&addr, sizeof(addr));
	if (rv) {
		die("connect");
	}

	// multiple pipelined requests
	
	std::vector<std::string> cmd;
	for (int i = 1; i < argc; ++i) {
		cmd.push_back(argv[i]);
	}
	bool ok = send_req(fd, cmd) == 0 && read_res(fd) == 0;
	close(fd);
	return ok ? 0 : 1;
}
