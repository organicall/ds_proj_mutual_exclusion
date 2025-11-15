# Get the C MPI compiler wrapper
MPICC = mpicc

# Set the compiler flags
# -std=c11: Use C11 standard
# -g: Include debugging symbols
# -Wall: Turn on all warnings
# -O2: Optimization level 2
CFLAGS = -std=c11 -g -Wall -O2

# Set the linker flags
# -lm: Link the math library (for fmax)
LDFLAGS = -lm

# The target executable
TARGET = gme_protocol_c

.PHONY: all clean

# Default target
all: $(TARGET)

# Rule to build the executable
$(TARGET): gme_protocol.c
	$(MPICC) $(CFLAGS) -o $(TARGET) gme_protocol.c $(LDFLAGS)

# Rule to clean up build files
clean:
	rm -f $(TARGET)