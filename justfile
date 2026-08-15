# Justfile for managing models.json

# Fetch latest models from command-code npm package
fetch-models:
	node scripts/extract-models.js

# Force re-fetch even if local models.json exists
fetch-models-force:
	rm -f models.json
	node scripts/extract-models.js

# Show current models count
models-count:
	@node -e "console.log(JSON.parse(require('fs').readFileSync('models.json')).models.length + ' models')"

# List all model IDs
models-list:
	@node -e "JSON.parse(require('fs').readFileSync('models.json')).models.forEach(m => console.log(m.id))"

# List models by provider
models-by-provider:
	@node -e "
	const { models } = JSON.parse(require('fs').readFileSync('models.json'));
	const byProvider = {};
	models.forEach(m => { byProvider[m.provider] = (byProvider[m.provider] || 0) + 1; });
	Object.entries(byProvider).sort().forEach(([p, c]) => console.log(p + ': ' + c));
	"

# Validate models.json syntax
validate-models:
	@node -e "JSON.parse(require('fs').readFileSync('models.json')); console.log('models.json is valid JSON')"

# Default target
default: fetch-models