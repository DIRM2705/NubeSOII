from enum import Enum

BLOCK_SIZE = 1024*1024

class UploadCodes(Enum):
	# success
	_PRESENT_FILE = 1
	_ABSENT_FILE = 0
	# fail
	_OUT_STORAGE = -1
	_IN_USE = -2