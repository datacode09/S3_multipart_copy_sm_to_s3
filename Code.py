from smb.SMBConnection import SMBConnection
import boto3
from boto3.s3.transfer import TransferConfig
import io

# SMB configuration
smb_server = 'your.smb.server'
smb_share = 'sharename'
smb_file_path = 'path/to/huge.sas7bdat'
smb_username = 'username'
smb_password = 'password'
smb_client_machine = 'myclient'
smb_domain = ''

# AWS configuration
aws_access_key_id = 'YOUR_ACCESS_KEY'
aws_secret_access_key = 'YOUR_SECRET_ACCESS_KEY'
aws_region = 'YOUR_AWS_REGION'
bucket_name = 'your-bucket'
s3_object_key = 'your/path/huge.sas7bdat'

# Transfer configuration (important for huge files)
MULTIPART_CHUNKSIZE = 100 * 1024 * 1024     # 100MB per part
MAX_CONCURRENCY = 10

# Custom file-like streaming object for SMB large files
class SMBStream(io.RawIOBase):
    def __init__(self, conn, share, path, filesize, chunksize):
        self.conn = conn
        self.share = share
        self.path = path
        self.filesize = filesize
        self.chunksize = chunksize
        self.position = 0

    def read(self, n=-1):
        if self.position >= self.filesize:
            return b''
        # Define how many bytes to read this time
        rsize = self.chunksize if n == -1 else min(n, self.chunksize)
        remaining = self.filesize - self.position
        rsize = min(rsize, remaining)
        buf = io.BytesIO()
        self.conn.retrieveFileFromOffset(self.share, self.path, buf, self.position, rsize)
        buf.seek(0)
        data = buf.read()
        self.position += len(data)
        return data

    def seekable(self):
        return False

    def readable(self):
        return True

# Connect to SMB
conn = SMBConnection(
    smb_username, smb_password, smb_client_machine, smb_server, smb_domain, use_ntlm_v2=True
)
assert conn.connect(smb_server, 139)

# Get file size
file_attrs = conn.getAttributes(smb_share, smb_file_path)
filesize = file_attrs.file_size

# Initialize S3 and transfer config
s3 = boto3.client(
    's3',
    aws_access_key_id=aws_access_key_id,
    aws_secret_access_key=aws_secret_access_key,
    region_name=aws_region
)
config = TransferConfig(
    multipart_threshold=MULTIPART_CHUNKSIZE,
    multipart_chunksize=MULTIPART_CHUNKSIZE,
    max_concurrency=MAX_CONCURRENCY,
    use_threads=True
)

# Upload as streaming multipart
smf_stream = SMBStream(conn, smb_share, smb_file_path, filesize, MULTIPART_CHUNKSIZE)
s3.upload_fileobj(
    Fileobj=smf_stream,
    Bucket=bucket_name,
    Key=s3_object_key,
    Config=config
)
print("Huge file upload complete.")
