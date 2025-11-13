package main

import (
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/linkedin/goavro/v2"
)

func main() {
	in := flag.String("in", "", "Input Avro OCF file (e.g., input.avro)")
	outDir := flag.String("out-dir", "", "Output directory (default: same as input)")
	parts := flag.Int("parts", 2, "Number of sub-files to create (>=1)")
	flag.Parse()

	if *in == "" || *parts < 1 {
		log.Fatalf("usage: --in=input.avro --parts=N [--out-dir=dir]")
	}

	if *outDir == "" {
		*outDir = filepath.Dir(*in)
	}
	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		log.Fatal(err)
	}

	if err := splitAvro(*in, *outDir, *parts); err != nil {
		log.Fatalf("split failed: %v", err)
	}
	log.Println("Done.")
}

func splitAvro(inPath, outDir string, parts int) error {
	f, err := os.Open(inPath)
	if err != nil {
		return err
	}
	defer f.Close()

	ocfReader, err := goavro.NewOCFReader(f)
	if err != nil {
		return fmt.Errorf("creating reader: %w", err)
	}

	schema := ocfReader.Codec().Schema()
	base := strings.TrimSuffix(filepath.Base(inPath), filepath.Ext(inPath))

	// Create writers
	writers := make([]*goavro.OCFWriter, parts)
	files := make([]*os.File, parts)
	for i := 0; i < parts; i++ {
		outPath := filepath.Join(outDir, fmt.Sprintf("%s.part-%03d.avro", base, i))
		fo, err := os.Create(outPath)
		if err != nil {
			return err
		}
		files[i] = fo

		writer, err := goavro.NewOCFWriter(goavro.OCFConfig{
			W:      fo,
			Schema: schema,
		})
		if err != nil {
			return err
		}
		writers[i] = writer
	}

	// Stream and round-robin split
	idx := 0
	for ocfReader.Scan() {
		datum, err := ocfReader.Read()
		if err != nil && err != io.EOF {
			return fmt.Errorf("read record: %w", err)
		}
		if datum != nil {
			err = writers[idx].Append([]interface{}{datum})
			if err != nil {
				return fmt.Errorf("append to part %d: %w", idx, err)
			}
			idx = (idx + 1) % parts
		}
	}

	// Close everything
	for i := 0; i < parts; i++ {
		if err := files[i].Close(); err != nil {
			return err
		}
	}
	return nil
}

