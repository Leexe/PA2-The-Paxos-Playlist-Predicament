PYTHON := python3
PIDS_FILE := .node_pids
NODES := 1 2 3 4 5

.PHONY: start add delete pause resume killall clean

start:
	@rm -f $(PIDS_FILE)
	@for id in $(NODES); do \
		$(PYTHON) node.py $$id & \
		echo $$! >> $(PIDS_FILE); \
	done
	@sleep 0.5

add:
	@test -n "$(NODE)" && test -n "$(SONG)" || { echo "Usage: make add NODE=<1-5> SONG=<5-digit-song>"; exit 1; }
	$(PYTHON) client.py add $(NODE) $(SONG)

delete:
	@test -n "$(NODE)" && test -n "$(SONG)" || { echo "Usage: make delete NODE=<1-5> SONG=<5-digit-song>"; exit 1; }
	$(PYTHON) client.py delete $(NODE) $(SONG)

pause:
	@test -n "$(NODE)" || { echo "Usage: make pause NODE=<1-5>"; exit 1; }
	$(PYTHON) client.py pause $(NODE)

resume:
	@test -n "$(NODE)" || { echo "Usage: make resume NODE=<1-5>"; exit 1; }
	$(PYTHON) client.py resume $(NODE)

killall:
	@if [ -f $(PIDS_FILE) ]; then \
		while read -r pid; do \
			kill $$pid 2>/dev/null || true; \
		done < $(PIDS_FILE); \
		rm -f $(PIDS_FILE); \
	fi
	@pkill -f "[n]ode\.py [1-5]" 2>/dev/null || true
	@sleep 0.2

clean:
	rm -f playlist_*.txt changes_*.log messages_*.log $(PIDS_FILE)
