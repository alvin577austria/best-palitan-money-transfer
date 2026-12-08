package com.bestpalitan.notificationservice;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class NotificationServiceApplication {
    public static void main(String[] args) {
        //SpringApplication.run(NotificationServiceApplication.class, args);

        List<String> list = Arrays.asList("hello", "world", "abcabcbb", "bbbbb", "pwwkew");

        for (String s : list) {
            System.out.println(s + " -> " + lengthOfLongestSubstring(s));
        }
    }

    private static int lengthOfLongestSubstring(String s) {
        Map<Character, Integer> map = new HashMap<>();
        int maxLength = 0;
        int start = 0;

        for (int end = 0; end < s.length(); end++) {
            char currentChar = s.charAt(end);

            if (map.containsKey(currentChar)) {
                start = Math.max(start, map.get(currentChar) + 1);
            }

            map.put(currentChar, end);
            maxLength = Math.max(maxLength, end - start + 1);
        }

        return maxLength;
    }

    /*private static int lengthOfLongestSubstring2(String s) {

        for (int i = 0; i < s.length(); i++) {
        }
    }*/

    private boolean isValid(String s) {
        Stack<Character> stack = new Stack<>();
        for (int i = 0; i < s.length(); i++) {
            Character c = s.charAt(i);
            if(c.equals('[') || c.equals('(') || c.equals('{') ) {
                // add to stack
                stack.push(c);
            } else {
                // pop
                if(c.equals(']')) {
                    if (stack.isEmpty() || !stack.pop().equals('[')) {
                        return false;
                    }
                } else if(c.equals(')')) {
                    if (stack.isEmpty() || !stack.pop().equals('(')) {
                        return false;
                    }
                } else if(c.equals('}')) {
                    if (stack.isEmpty() || !stack.pop().equals('{')) {
                        return false;
                    }
                }
            }
        }
        return stack.isEmpty();
    }

    private int[] getStringIndex(int[] nums, int targer) {
        //return haystack.indexOf(needle);
        int[] result = new int{-1, -1};
        boolean start, end = false;
        int total = nums.length;
        for(int i = 0; i < nums.length; i++) {
            if(!start) {
                if(nums[i] == targer) {
                    start = true;
                    result[0] = i;
                }
            }
            if(!end) {
                if(nums[total-i-1] == targer) {
                    result[1] = total-i-1;
                    end = true;
                }
            }
        }
        return result;
    }

}
