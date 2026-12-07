ARTIFACT = actuator
PLATFORM ?= x86_64
BUILD_PROFILE ?= debug
CONFIG_NAME ?= $(PLATFORM)-$(BUILD_PROFILE)
OUTPUT_DIR = build/$(CONFIG_NAME)
TARGET = $(OUTPUT_DIR)/$(ARTIFACT)
CC = qcc -Vgcc_nto$(PLATFORM)
COMMON_DIR ?= ../common
CFLAGS = -std=gnu11 -Wall -Wextra -g
ifeq ($(BUILD_PROFILE),release)
CFLAGS += -O2
else
CFLAGS += -O0
endif
.PHONY: all clean rebuild
all: $(TARGET)
$(TARGET): src/actuator_safety.c $(COMMON_DIR)/irrigation_ipc.h
	@mkdir -p $(OUTPUT_DIR)
	$(CC) $(CFLAGS) -I$(COMMON_DIR) $< -o $@
clean:
	rm -rf $(OUTPUT_DIR)
rebuild:
	$(MAKE) clean
	$(MAKE) all
