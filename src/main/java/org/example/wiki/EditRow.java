package org.example.wiki;

public record EditRow(
        long id,
        String type,
        int namespace,
        String title,
        int commentLength,
        String user,
        boolean bot,
        boolean minor,
        String serverName,
        String wiki,
        int lengthOld,
        int lengthNew,
        int byteDelta,
        long revisionOld,
        long revisionNew,
        long eventTimestamp,
        long ingestTime
) {

    public static String header() {
        return "id,type,namespace,title,comment_length,user,bot,minor,server_name,wiki,"
                + "length_old,length_new,byte_delta,revision_old,revision_new,event_timestamp,ingest_time";
    }

    public String toCsv() {
        StringBuilder line = new StringBuilder();
        line.append(id).append(',');
        line.append(quote(type)).append(',');
        line.append(namespace).append(',');
        line.append(quote(title)).append(',');
        line.append(commentLength).append(',');
        line.append(quote(user)).append(',');
        line.append(bot).append(',');
        line.append(minor).append(',');
        line.append(quote(serverName)).append(',');
        line.append(quote(wiki)).append(',');
        line.append(lengthOld).append(',');
        line.append(lengthNew).append(',');
        line.append(byteDelta).append(',');
        line.append(revisionOld).append(',');
        line.append(revisionNew).append(',');
        line.append(eventTimestamp).append(',');
        line.append(ingestTime);
        return line.toString();
    }

    private static String quote(String value) {
        String safe = value == null ? "" : value.replace("\"", "\"\"");
        return "\"" + safe + "\"";
    }
}
