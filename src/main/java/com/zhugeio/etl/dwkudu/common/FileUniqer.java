package com.zhugeio.etl.dwkudu.common;

import org.apache.commons.io.IOUtils;
import org.apache.commons.lang.StringUtils;
import org.apache.log4j.Logger;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class FileUniqer {

	static Logger logger = Logger.getLogger(FileUniqer.class);

	public static ArrayList<String> uniq(List<String> data, Integer[] indexes) {

		ArrayList<String> gpData = new ArrayList<String>();
		String line = null;
		Set<String> uniqSets = new HashSet<String>();
		int dataNum = data.size();
		while (--dataNum >= 0) {
			line = data.get(dataNum);
			if(StringUtils.isBlank(line)){
				continue;
			}
			String uniq = getUniq(line, indexes);
			if (uniqSets.contains(uniq)) {
				continue;
			} else {
				gpData.add(line);
				uniqSets.add(uniq);
			}
		}
		return gpData;
	}

	public static void uniqDeviceEmpty(List<String> data, List<String> uniqBufferEmpty, Integer[] indexes) {

		String line = null;
		Set<String> uniqSets = new HashSet<String>();
		int dataNum = data.size();
		while (--dataNum >= 0) {
			line = data.get(dataNum);
			if(StringUtils.isBlank(line)){
				continue;
			}
			String uniq = getUniq(line, indexes);
			if (!isDeviceEmpty(line)) {
				continue;
			} else if (uniqSets.contains(uniq)) {
				continue;
			} else {
				String[] tmpArray = line.split("\t");
				tmpArray[7] = "\\N";
				uniqBufferEmpty.add(StringUtils.join(tmpArray,"\t"));
				uniqSets.add(uniq);
			}
		}

	}

	public static void uniqDeviceNotEmpty(List<String> data, List<String> uniqBufferNotEmpty, Integer[] indexes) {
		String line = null;
		Set<String> uniqSets = new HashSet<String>();
		int dataNum = data.size();
		while (--dataNum >= 0) {
			line = data.get(dataNum);
			if(StringUtils.isBlank(line)){
				continue;
			}
			String uniq = getUniq(line, indexes);
			if (isDeviceEmpty(line)) {
				continue;
			} else if (uniqSets.contains(uniq)) {
				continue;
			} else {
				uniqBufferNotEmpty.add(line);
				uniqSets.add(uniq);
			}
		}

	}

	public static boolean isDeviceEmpty(String line) {
		String emptyString = "zhuge.io";
		int index = 7;
		return emptyString.equals(line.split("\t")[index]);
	}

	public static String getUniq(String line, Integer[] indexes) {
		List<String> targetFields = getNeededField(line, indexes);
		return getUniq(targetFields);
	}

	public static List<String> getNeededField(String line, Integer[] indexes) {
		String[] fileds = line.split("\t");
		List<String> targetFields = new ArrayList<>();
		for (int i = 0; i < indexes.length; i++) {
			targetFields.add(fileds[indexes[i]]);
		}
		return targetFields;
	}

	public static String getUniq(List<String> targetFields) {
		return StringUtils.join(targetFields, "_");
	}

}
