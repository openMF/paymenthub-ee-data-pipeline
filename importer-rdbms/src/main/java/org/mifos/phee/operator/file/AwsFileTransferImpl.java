package org.mifos.phee.operator.file;

import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.model.S3Object;
import com.amazonaws.services.s3.model.S3ObjectInputStream;
import com.amazonaws.util.IOUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;

@Service
public class AwsFileTransferImpl implements FileTransferService {

    private Logger logger = LoggerFactory.getLogger(this.getClass());

    @Autowired
    private AmazonS3 s3Client;

    @Override
    public String downloadFile(String fileName, String bucketName) {
        // an S3 error (no such key, the store unreachable) is a failed download, tried again by the caller, not an
        // exception that rolls back the record being processed (PHEE-520 review)
        try (S3Object s3Object = s3Client.getObject(bucketName, fileName);
                S3ObjectInputStream inputStream = s3Object.getObjectContent()) {
            byte[] content = IOUtils.toByteArray(inputStream);
            File file = new File(fileName);
            try (FileOutputStream fos = new FileOutputStream(file)) {
                fos.write(content);
            }
            logger.debug("File {} downloaded at path {}", fileName, file.getAbsolutePath());
            return file.getAbsolutePath();
        } catch (IOException | com.amazonaws.SdkClientException e) {
            logger.error("Could not download {} from bucket {}: {}", fileName, bucketName, e.toString());
        }
        return null;
    }

}
