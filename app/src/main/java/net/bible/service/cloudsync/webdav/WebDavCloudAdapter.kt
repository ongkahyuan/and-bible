/*
 * Copyright (c) 2025-2026 AndBible contributors.
 *
 * This file is part of AndBible: Bible Study (http://github.com/AndBible/and-bible).
 *
 * AndBible is free software: you can redistribute it and/or modify it under the
 * terms of the GNU General Public License as published by the Free Software Foundation,
 * either version 3 of the License, or (at your option) any later version.
 *
 * AndBible is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY;
 * without even the implied warranty of MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
 * See the GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License along with AndBible.
 * If not, see http://www.gnu.org/licenses/.
 */

package net.bible.service.cloudsync.webdav

import android.util.Log
import com.thegrizzlylabs.sardineandroid.DavResource
import com.thegrizzlylabs.sardineandroid.Sardine
import com.thegrizzlylabs.sardineandroid.impl.OkHttpSardine
import com.thegrizzlylabs.sardineandroid.impl.SardineException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext
import net.bible.android.database.SyncConfiguration
import net.bible.android.view.activity.base.ActivityBase
import net.bible.service.cloudsync.CloudAdapter
import net.bible.service.cloudsync.CloudFile
import net.bible.service.cloudsync.DownloadProgressListener
import net.bible.service.cloudsync.GZIP_MIMETYPE
import net.bible.service.cloudsync.SyncableDatabaseAccessor
import net.bible.service.common.CommonUtils
import java.io.File
import java.io.FileNotFoundException
import java.io.IOException
import java.io.OutputStream
import java.util.UUID
import kotlin.coroutines.coroutineContext

private const val WEBDAV_TAG = "WebDavSync"
private const val FOLDER_MIMETYPE = "DIR"
private const val WEBDAV_SECRET_FILE_NAME_KEY = "webDavSecretFile"
private const val DOWNLOAD_CHUNK_SIZE = 8 * 1024 * 1024

class WebDavCloudAdapter(
    private val serverUrl: String?,
    private val username: String?,
    private val password: String?,
    folderPath: String? = null
) : CloudAdapter {
    private var sardine: Sardine? = null

    private val baseFolderPath: String? = folderPath?.trim()
        ?.removePrefix("/")
        ?.removeSuffix("/")
        ?.replace(Regex("/+"), "/")
        ?.takeIf { it.isNotBlank() }
        ?.let { "/$it" }

    private var _baseUrl: String? = null
    private lateinit var baseUrl: String

    private fun getBaseUrl(): String {
        if (_baseUrl == null) {
            _baseUrl = joinUrl(serverUrl!!, baseFolderPath ?: "")
            try {
                sardine!!.createDirectory(_baseUrl!!)
            } catch (_: IOException) { }
        }
        baseUrl = _baseUrl!!
        return baseUrl
    }

    override val signedIn: Boolean get() = sardine != null

    override suspend fun signIn(activity: ActivityBase): Boolean = withContext(Dispatchers.IO) {
        if (serverUrl.isNullOrBlank() || username.isNullOrBlank() || password.isNullOrBlank()) {
            Log.e(WEBDAV_TAG, "Missing credentials")
            return@withContext false
        }
        try {
            val s = OkHttpSardine()
            s.setCredentials(username, password)
            val testUrl = joinUrl(serverUrl, baseFolderPath ?: "")
            s.list(testUrl, 0)
            sardine = s
            true
        } catch (e: Exception) {
            Log.e(WEBDAV_TAG, "WebDAV sign in failed", e)
            false
        }
    }

    override suspend fun signOut() {
        sardine = null
    }

    override suspend fun get(id: String): CloudFile {
        val resources = sardine!!.list(id, 0)
        if (resources.isEmpty()) throw FileNotFoundException("Not found: $id")
        val r = resources.first()
        val cleanId = id.trimEnd('/')
        return CloudFile(
            id = cleanId,
            name = r.name,
            size = r.contentLength ?: 0,
            createdTime = r.modified?.time ?: r.creation?.time ?: 0,
            parentId = cleanId.substringBeforeLast('/').ifEmpty { "/" }
        )
    }

    override suspend fun listFiles(
        parentsIds: List<String>?,
        name: String?,
        mimeType: String?,
        createdTimeAtLeast: Long?
    ): List<CloudFile> {
        val folders = if (parentsIds.isNullOrEmpty()) listOf(getBaseUrl()) else parentsIds

        val results = folders.flatMap { folder ->
            val cleanFolder = folder.trimEnd('/')
            sardine!!.list(folder, 1)
                .filterNot { it.isDirectory && it.name == cleanFolder.substringAfterLast('/') }
                .map { resource -> Pair(resource, folder) }
        }

        var filtered: List<Pair<DavResource, String>> = results
        if (name != null) {
            filtered = filtered.filter { (resource, _) -> resource.name == name }
        }
        if (mimeType != null) {
            filtered = if (mimeType == FOLDER_MIMETYPE) {
                filtered.filter { (resource, _) -> resource.isDirectory }
            } else {
                filtered.filter { (resource, _) -> resource.contentType == mimeType }
            }
        }
        if (createdTimeAtLeast != null) {
            filtered = filtered.filter { (resource, _) -> (resource.modified?.time ?: 0) >= createdTimeAtLeast }
        }
        return filtered.map { (resource, folder) -> resource.toCloudFile(folder) }
    }

    override suspend fun getFolders(parentId: String): List<CloudFile> =
        listFiles(parentsIds = listOf(parentId), mimeType = FOLDER_MIMETYPE)

    override suspend fun download(id: String, outputStream: OutputStream, onProgress: DownloadProgressListener?) {
        sardine!!.get(id).use { input ->
            if (onProgress == null) {
                input.copyTo(outputStream)
            } else {
                // Capture the context here (suspend scope); the progress callback below runs on this
                // blocking thread and can't itself suspend.
                val ctx = coroutineContext
                val buffer = ByteArray(DOWNLOAD_CHUNK_SIZE)
                var total = 0L
                while (true) {
                    val read = input.read(buffer)
                    if (read == -1) break
                    outputStream.write(buffer, 0, read)
                    total += read
                    // Cooperatively abort at this chunk boundary if the sync coroutine was cancelled
                    // (sign-out / service stop), instead of blocking to the read timeout.
                    ctx.ensureActive()
                    onProgress(total)
                }
                outputStream.flush()
            }
        }
    }

    override suspend fun createNewFolder(name: String, parentId: String?): CloudFile {
        val parentPath = parentId ?: getBaseUrl()
        val folderUrl = joinUrl(parentPath, name)
        try {
            sardine!!.createDirectory(folderUrl)
        } catch (e: SardineException) {
            if (e.statusCode != 405) throw e
            Log.w(WEBDAV_TAG, "MKCOL not allowed (server limitation), proceeding assuming directory may already exist: $folderUrl")
        }
        return CloudFile(
            id = folderUrl,
            name = name,
            size = 0,
            createdTime = System.currentTimeMillis(),
            parentId = parentPath
        )
    }

    override suspend fun upload(name: String, file: File, parentId: String): CloudFile {
        val remoteUrl = joinUrl(parentId, name)
        val createdTimeSeconds = System.currentTimeMillis() / 1000
        sardine!!.put(remoteUrl, file, GZIP_MIMETYPE)
        return CloudFile(
            id = remoteUrl,
            name = name,
            size = file.length(),
            createdTime = createdTimeSeconds * 1000,
            parentId = parentId
        )
    }

    override suspend fun delete(id: String) {
        sardine!!.delete(id)
    }

    override suspend fun isSyncFolderKnown(dbDef: SyncableDatabaseAccessor<*>, name: String, id: String): Boolean {
        val secretFileName = dbDef.dao.getString(WEBDAV_SECRET_FILE_NAME_KEY) ?: return false
        return try {
            val secretUrl = joinUrl(id, secretFileName)
            sardine!!.list(secretUrl, 0)
            true
        } catch (e: SardineException) {
            if (e.statusCode == 404 || e.statusCode == 410) {
                dbDef.dao.removeConfig(WEBDAV_SECRET_FILE_NAME_KEY)
                return false
            }
            throw e
        }
    }

    override suspend fun makeSyncFolderKnown(
        dbDef: SyncableDatabaseAccessor<*>,
        name: String,
        id: String
    ) {
        val secretFileName = "device-known-${CommonUtils.deviceIdentifier}-${UUID.randomUUID()}"
        val secretUrl = joinUrl(id, secretFileName)
        val tmpFile = File.createTempFile("webdav-secret", null)
        sardine!!.put(secretUrl, tmpFile, "application/octet-stream")
        tmpFile.delete()
        dbDef.dao.setConfig(WEBDAV_SECRET_FILE_NAME_KEY, secretFileName)
    }

    override fun getConfigs(dbDef: SyncableDatabaseAccessor<*>): List<SyncConfiguration> {
        return listOf(
            dbDef.dao.getConfig(WEBDAV_SECRET_FILE_NAME_KEY)
        ).filterNotNull()
    }
}

private fun DavResource.toCloudFile(parentFolderUrl: String): CloudFile {
    val fullUrl = joinUrl(parentFolderUrl, name)
    return CloudFile(
        id = fullUrl,
        name = name,
        size = contentLength ?: 0,
        createdTime = modified?.time ?: creation?.time ?: 0,
        parentId = parentFolderUrl.trimEnd('/')
    )
}

private fun joinUrl(vararg segments: String): String {
    return segments
        .map { it.trim('/') }
        .filter { it.isNotEmpty() }
        .joinToString("/")
}
