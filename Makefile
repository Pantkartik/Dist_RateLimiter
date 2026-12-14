.PHONY: test clean

test:
	gradle --no-daemon test

clean:
	gradle --no-daemon clean
