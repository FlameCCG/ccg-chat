clean-dangling:
	docker image prune -f

enter: clean-dangling