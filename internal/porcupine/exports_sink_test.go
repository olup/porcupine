package porcupine

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"sync"
)

type exportTestS3 struct {
	mu                         sync.Mutex
	seq                        int
	parts                      map[string][][]byte
	objects                    map[string][]byte
	aborts, deletes, completes int
	onComplete                 func()
	failComplete, failDelete   bool
}

func (f *exportTestS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/xml")
	f.mu.Lock()
	if f.parts == nil {
		f.parts = map[string][][]byte{}
		f.objects = map[string][]byte{}
	}
	switch {
	case r.Method == "POST" && r.URL.Query().Has("uploads"):
		f.seq++
		id := fmt.Sprintf("upload-%d", f.seq)
		f.parts[id] = nil
		f.mu.Unlock()
		fmt.Fprintf(w, `<InitiateMultipartUploadResult><UploadId>%s</UploadId></InitiateMultipartUploadResult>`, id)
	case r.Method == "PUT":
		body, _ := io.ReadAll(r.Body)
		id := r.URL.Query().Get("uploadId")
		f.parts[id] = append(f.parts[id], body)
		f.mu.Unlock()
		w.Header().Set("ETag", `"part"`)
	case r.Method == "POST":
		f.completes++
		id := r.URL.Query().Get("uploadId")
		f.objects[r.URL.Path] = bytes.Join(f.parts[id], nil)
		delete(f.parts, id)
		hook, fail := f.onComplete, f.failComplete
		f.mu.Unlock()
		if hook != nil {
			hook()
		}
		if fail {
			w.WriteHeader(403)
			io.WriteString(w, `<Error><Code>AccessDenied</Code><Message>private store error</Message></Error>`)
			return
		}
		io.WriteString(w, `<CompleteMultipartUploadResult><ETag>"completed"</ETag></CompleteMultipartUploadResult>`)
	case r.Method == "DELETE" && r.URL.Query().Has("uploadId"):
		f.aborts++
		delete(f.parts, r.URL.Query().Get("uploadId"))
		f.mu.Unlock()
		w.WriteHeader(204)
	case r.Method == "DELETE":
		f.deletes++
		fail := f.failDelete
		if !fail {
			delete(f.objects, r.URL.Path)
		}
		f.mu.Unlock()
		if fail {
			w.WriteHeader(403)
			io.WriteString(w, `<Error><Code>AccessDenied</Code></Error>`)
		} else {
			w.WriteHeader(204)
		}
	default:
		f.mu.Unlock()
		w.WriteHeader(400)
	}
}
