/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.blob;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;

import jakarta.jms.JMSException;

import org.apache.activemq.command.ActiveMQBlobMessage;

/**
 * {@link BlobUploadStrategy} and {@link BlobDownloadStrategy} implementation which use the local filesystem for storing
 * the payload
 *
 */
public class FileSystemBlobStrategy implements BlobUploadStrategy, BlobDownloadStrategy{


    private final BlobTransferPolicy policy;
    private File rootFile;

    public FileSystemBlobStrategy(final BlobTransferPolicy policy) throws MalformedURLException, URISyntaxException  {
        this.policy = policy;

        createRootFolder();
    }

    /**
     * Create the root folder if not exist
     *
     * @throws MalformedURLException
     * @throws URISyntaxException
     */
    protected void createRootFolder() throws MalformedURLException, URISyntaxException {
        rootFile = new File(new URL(policy.getUploadUrl()).toURI());
        if (rootFile.exists() == false) {
            rootFile.mkdirs();
        } else if (rootFile.isDirectory() == false) {
            throw new IllegalArgumentException("Given url is not a directory " + rootFile );
        }
    }
    /*
     * (non-Javadoc)
     * @see org.apache.activemq.blob.BlobUploadStrategy#uploadFile(org.apache.activemq.command.ActiveMQBlobMessage, java.io.File)
     */
    public URL uploadFile(ActiveMQBlobMessage message, File file) throws JMSException, IOException {
        try(FileInputStream fis = new FileInputStream(file)) {
            return uploadStream(message, fis);
        }
    }

    /*
     * (non-Javadoc)
     * @see org.apache.activemq.blob.BlobUploadStrategy#uploadStream(org.apache.activemq.command.ActiveMQBlobMessage, java.io.InputStream)
     */
    public URL uploadStream(ActiveMQBlobMessage message, InputStream in) throws JMSException, IOException {
        ActiveMQBlobMessage target = message;
        if (message.getURL() != null) {
            // the URL is the one of an earlier upload, which must not be overwritten
            target = (ActiveMQBlobMessage) message.copy();
            target.setURL(null);
        }
        File f = getFile(target);
        try(FileOutputStream out = new FileOutputStream(f)) {
            byte[] buffer = new byte[policy.getBufferSize()];
            for (int c = in.read(buffer); c != -1; c = in.read(buffer)) {
                out.write(buffer, 0, c);
                out.flush();
            }
        }
        // File.toURL() is deprecated
        return f.toURI().toURL();
    }

    /*
     * (non-Javadoc)
     * @see org.apache.activemq.blob.BlobDownloadStrategy#deleteFile(org.apache.activemq.command.ActiveMQBlobMessage)
     */
    public void deleteFile(ActiveMQBlobMessage message) throws IOException, JMSException {
        if (message.getURL() == null) {
            return;
        }
        File f = getFile(message);
        if (f.exists()) {
            if (f.delete() == false) throw new IOException("Unable to delete file " + f);
        }
    }

    /**
     * Returns a {@link FileInputStream} for the give {@link ActiveMQBlobMessage}, or null when it has no URL
     */
    public InputStream getInputStream(ActiveMQBlobMessage message) throws IOException, JMSException {
        if (message.getURL() == null) {
            return null;
        }
        return new FileInputStream(getFile(message));
    }

    /**
     * Return the {@link File} for the {@link ActiveMQBlobMessage}. An upload uses this method,
     * and so does a download or a delete of a message that has a URL, so a subclass can override
     * it to select another file.
     * <p>
     * A message without a URL is uploaded, its message id names the file. Otherwise it is the
     * file that the URL points to, which has to be below the upload folder unless the policy
     * accepts any message URL.
     * <p>
     * A download or a delete of a message without a URL does not use this method, because the
     * message has no blob. A subclass that finds the blob by the message id has to override
     * {@link #getInputStream(ActiveMQBlobMessage)} and {@link #deleteFile(ActiveMQBlobMessage)}.
     *
     * @param message
     * @return file
     * @throws JMSException
     * @throws IOException
     */
    protected File getFile(ActiveMQBlobMessage message) throws JMSException, IOException {
        if (message.getURL() == null) {
            return getFileForMessageId(message);
        }
        policy.checkProtocolAllowed("file");
        // Do some checks on the received URL protocol
        String protocol = message.getURL().getProtocol();
        if (!"file".contentEquals(protocol)) {
            throw new IOException("The message URL protocol is incorrect");
        }

        try {
            return checkFile(new File(message.getURL().toURI()), policy.isUseMessageUrlOnConsume());
        } catch (URISyntaxException e) {
            IOException ioe = new IOException("Unable to open file for message " + message);
            ioe.initCause(e);
            throw ioe;
        }
    }

    private File getFileForMessageId(ActiveMQBlobMessage message) throws JMSException, IOException {
        policy.checkProtocolAllowed("file");
        if (message.getJMSMessageID() == null) {
            throw new JMSException("The message has no message id to create the file name from");
        }
        //replace all : with _ to make windows more happy
        String fileName = message.getJMSMessageID().replaceAll(":", "_");
        return checkFile(new File(rootFile, fileName), false);
    }

    /**
     * Checks that the path as written is below the upload folder, unless any folder is allowed.
     * A symbolic link may lead elsewhere, unless the policy does not follow links.
     */
    private File checkFile(File file, boolean anyFolder) throws IOException {
        final Path root = rootFile.toPath().toAbsolutePath().normalize();
        final Path path = file.toPath().toAbsolutePath().normalize();
        final boolean belowRoot = path.startsWith(root) && !path.equals(root);
        if (!belowRoot && (!anyFolder || path.getParent() == null)) {
            throw new IOException("The message URL path is outside the upload URL path."
                + " Other URLs are accepted with " + BlobTransferPolicy.USE_MESSAGE_URL_ON_CONSUME_PROPERTY);
        }
        if (!policy.isFollowSymbolicLinks()) {
            // in another folder only the file itself is checked
            Path current = belowRoot ? root : path.getParent();
            for (Path name : current.relativize(path)) {
                current = current.resolve(name);
                if (isLink(current)) {
                    throw new IOException("The blob is reached through the link " + current
                        + " and links are disabled on the blob transfer policy");
                }
            }
        }
        // the file system resolves ".." after a link differently, so return the path that was checked
        return path.toFile();
    }

    private static boolean isLink(Path path) throws IOException {
        try {
            final BasicFileAttributes attributes =
                Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            // a directory junction on Windows is reported as other
            return attributes.isSymbolicLink() || attributes.isOther();
        } catch (NoSuchFileException e) {
            return false;
        }
    }
}
