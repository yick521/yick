package com.zhugeio.etl.dwkudu.common;

import java.io.IOException;
import java.util.*;
import java.util.function.Consumer;

public class SimpleConfig {

	private Properties props = new Properties();

	private SimpleConfig() {

	}

	public static SimpleConfig config(String path) {
		try {
			SimpleConfig config = new SimpleConfig();
			config.props.load(SimpleConfig.class.getResourceAsStream(path));
			return config;
		} catch (IOException e) {
			throw new RuntimeException(e);
		}

	}

	public String get(String key) {
		return props.getProperty(key);
	}

	public int getInt(String key) {
		return Integer.parseInt(props.getProperty(key));
	}

	public List<String> getStringList(String key) {
		String val = props.getProperty(key);
		if (val == null || val.trim().length() == 0)
			return Collections.emptyList();
		return Arrays.asList(val.split(","));
	}
	
	public List<Integer> getIntegerList(String key) {
		List<String> orgin = getStringList(key);
		List<Integer> integers = new ArrayList<>();
		orgin.forEach(new Consumer<String>() {

			@Override
			public void accept(String t) {
				integers.add(Integer.parseInt(t));
			}
		});

		return integers;
	}
}
