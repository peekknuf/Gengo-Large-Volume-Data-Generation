package environment

import (
	"fmt"
	"os"
	"strings"

	"github.com/joho/godotenv"
)

func Load(envFile string) (map[string]string, error) {
	settings := make(map[string]string)
	if envFile != "" {
		values, err := godotenv.Read(envFile)
		if err != nil {
			return nil, fmt.Errorf("cannot read environment file; check its path and dotenv syntax")
		}
		for key, value := range values {
			settings[strings.ToUpper(key)] = value
		}
	}
	for _, entry := range os.Environ() {
		key, value, _ := strings.Cut(entry, "=")
		settings[strings.ToUpper(key)] = value
	}
	return settings, nil
}
