const express = require('express');
const mariadb = require('mariadb');
const app = express();
require('dotenv').config();
// 1. Create a Pool (Configure with your credentials)
const pool = mariadb.createPool({
    host: process.env.HOST, 
    user: process.env.DB_USER, 
    password: process.env.PASSWORD,
    database: process.env.DB,
    connectionLimit: 5
});

app.get('/v1/streams', async (req, res) => {
    let conn;
    try {
        conn = await pool.getConnection();

        // 2. The SQL Query
        // We JOIN 'category' with 'titles' to get everything in one go.
        // We select specific columns to avoid naming conflicts (e.g., both tables have an 'id').
        const query = `
                SELECT 
                c.id AS cat_id,
                c.category AS cat_name,
                t.id AS stream_id,
                t.title AS stream_title,
                t.thumbnail,
                t.timestamp AS start_time,
                t.endtime AS end_time
                FROM category c
                LEFT JOIN titles t 
                ON c.id = t.category 
                AND t.endtime >= UNIX_TIMESTAMP() -- KEEPS ONLY FINISHED STREAMS
                ORDER BY t.timestamp ASC
        `;

        const rows = await conn.query(query);

        // 3. Data Transformation (The Grouping Logic)
        // SQL returns flat rows. We need to convert this into a nested JSON structure.
        const categoriesMap = new Map();

        for (const row of rows) {
            // If we haven't seen this category yet, initialize it
            if (!categoriesMap.has(row.cat_id)) {
                categoriesMap.set(row.cat_id, {
                    category: row.cat_name,
                    id: row.cat_id,
                    streams: [] // Initialize empty array for streams
                });
            }

            // If there is a stream associated (LEFT JOIN might return nulls if a category has no streams)
            if (row.stream_id) {
                // Add the stream to the correct category
                categoriesMap.get(row.cat_id).streams.push({
                    "title": row.stream_title,
                    "uri": `/watch/${row.stream_id}`,
                    "thumbnail": row.thumbnail,
                    "timestamp": row.start_time,
                    "endtime": row.end_time
                });
            }
        }

        // Convert the Map values back to an Array
        const categoriesArray = Array.from(categoriesMap.values());

        // 4. Send the Response
        res.json({
            success: true,
            timestamp: Math.floor(Date.now() / 1000), // Current Unix Timestamp
            categories: categoriesArray
        });

    } catch (err) {
        console.error("Database Error:", err);
        res.status(500).json({
            success: false,
            timestamp: Math.floor(Date.now() / 1000),
            error: "Internal Server Error"
        });
    } finally {
        if (conn) conn.release(); // Always release the connection back to the pool
    }
});

app.get('/v1/streams/live', async (req, res) => {
    let conn;
    try {
        conn = await pool.getConnection();

        // The Query: ONLY returns streams that are active right this second
        const query = `
            SELECT 
                c.id AS cat_id,
                c.category AS cat_name,
                t.id AS stream_id,
                t.title AS stream_title,
                t.thumbnail,
                t.timestamp AS start_time,
                t.endtime AS end_time
            FROM category c
            LEFT JOIN titles t ON c.id = t.category 
                AND t.timestamp <= UNIX_TIMESTAMP()  -- Started in the past
                AND t.endtime >= UNIX_TIMESTAMP()    -- Ends in the future
            ORDER BY t.timestamp ASC
        `;

        const rows = await conn.query(query);

        // --- Same Grouping Logic as Before ---
        const categoriesMap = new Map();

        for (const row of rows) {
            if (!categoriesMap.has(row.cat_id)) {
                categoriesMap.set(row.cat_id, {
                    category: row.cat_name,
                    id: row.cat_id,
                    streams: [] 
                });
            }

            if (row.stream_id) {
                categoriesMap.get(row.cat_id).streams.push({
                    "title": row.stream_title,
                    "uri": `/watch/${row.stream_id}`,
                    "thumbnail": row.thumbnail,
                    "timestamp": row.start_time,
                    "endtime": row.end_time
                });
            }
        }

        res.json({
            success: true,
            timestamp: Math.floor(Date.now() / 1000),
            categories: Array.from(categoriesMap.values())
        });

    } catch (err) {
        console.error("Database Error:", err);
        res.status(500).json({ success: false, error: "Internal Server Error" });
    } finally {
        if (conn) conn.release();
    }
});

app.get('/v1/streams/24h', async (req, res) => {
    let conn;
    try {
        conn = await pool.getConnection();

        // The Query: 
        // 1. t.endtime >= UNIX_TIMESTAMP() -> Filters out streams that have already finished
        // 2. t.timestamp <= (UNIX_TIMESTAMP() + 86400) -> Filters out streams starting more than 24h from now
        const query = `
            SELECT 
                c.id AS cat_id,
                c.category AS cat_name,
                t.id AS stream_id,
                t.title AS stream_title,
                t.thumbnail,
                t.timestamp AS start_time,
                t.endtime AS end_time
            FROM category c
            LEFT JOIN titles t ON c.id = t.category 
                AND t.endtime >= UNIX_TIMESTAMP()             -- Must not be finished
                AND t.timestamp <= (UNIX_TIMESTAMP() + 86400) -- Must start within the next 24 hours
            ORDER BY t.timestamp ASC
        `;

        const rows = await conn.query(query);

        // --- Data Transformation (Same Grouping Logic) ---
        const categoriesMap = new Map();

        for (const row of rows) {
            if (!categoriesMap.has(row.cat_id)) {
                categoriesMap.set(row.cat_id, {
                    category: row.cat_name,
                    id: row.cat_id,
                    streams: [] 
                });
            }

            if (row.stream_id) {
                categoriesMap.get(row.cat_id).streams.push({
                    "title": row.stream_title,
                    "uri": `/watch/${row.stream_id}`,
                    "thumbnail": row.thumbnail,
                    "timestamp": row.start_time,
                    "endtime": row.end_time
                });
            }
        }

        res.json({
            success: true,
            timestamp: Math.floor(Date.now() / 1000),
            categories: Array.from(categoriesMap.values())
        });

    } catch (err) {
        console.error("Database Error:", err);
        res.status(500).json({ success: false, error: "Internal Server Error" });
    } finally {
        if (conn) conn.release();
    }
});

app.get('/v1/stream/:uri', async (req, res) => {
    let conn;
    try {
        const requestedUri = req.params.uri;
        conn = await pool.getConnection();

        // Updated Query: Now fetching 't.twitchChat'
        const query = `
            SELECT 
                c.category AS category_name,
                t.title AS stream_title,
                t.twitchChat,        -- <--- NEW COLUMN
                s.iframe, 
                s.customText 
            FROM titles t
            JOIN category c ON t.category = c.id
            LEFT JOIN streams s ON t.id = s.stream -- Use LEFT JOIN so chat/title load even if no streams exist yet
            WHERE t.id = ?       
        `;

        const rows = await conn.query(query, [requestedUri]);

        if (rows.length > 0) {
            // Data Transformation
            const firstRow = rows[0];
            const fullTitle = `${firstRow.category_name} - ${firstRow.stream_title}`;

            // Map streams (filter out nulls if LEFT JOIN returned empty streams)
            const contentArray = rows
                .filter(r => r.iframe) 
                .map(r => ({
                    iframe: r.iframe,
                    customText: r.customText || null
                }));

            res.json({
                success: true,
                timestamp: Math.floor(Date.now() / 1000),
                title: fullTitle,
                twitchChat: firstRow.twitchChat || null, // <--- SENDING CHAT HERE
                content: contentArray
            });
        } else {
            res.status(404).json({ success: false, error: "Stream not found" });
        }

    } catch (err) {
        console.error("Database Error:", err);
        res.status(500).json({ success: false, error: "Internal Server Error" });
    } finally {
        if (conn) conn.release();
    }
});

app.listen(3950, () => {
    console.log('Server running on port 3950');
});